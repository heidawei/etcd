// Copyright 2025 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backend

import (
	"archive/tar"
	"io"
	"os"
	"path/filepath"
	"time"

	humanize "github.com/dustin/go-humanize"
	"go.uber.org/zap"
)

// pebbleSnapshot implements the Snapshot interface using Pebble's physical
// Checkpoint mechanism. The checkpoint creates hard-links to the underlying
// SST files and is streamed as a tar archive via WriteTo.
type pebbleSnapshot struct {
	checkpointDir string
	db            *pebbleBackend
	stopc         chan struct{}
	donec         chan struct{}
	size          int64
}

func newPebbleSnapshot(b *pebbleBackend) *pebbleSnapshot {
	tmpParent, err := os.MkdirTemp("", "pebble-checkpoint-")
	if err != nil {
		b.lg.Fatal("failed to create temp dir for pebble checkpoint", zap.Error(err))
	}
	checkpointDir := filepath.Join(tmpParent, "checkpoint")

	// Flush the memtable so all committed data is in SST files.
	if err := b.db.Flush(); err != nil {
		os.RemoveAll(tmpParent)
		b.lg.Fatal("failed to flush pebble before checkpoint", zap.Error(err))
	}

	if err := b.db.Checkpoint(checkpointDir); err != nil {
		os.RemoveAll(tmpParent)
		b.lg.Fatal("failed to create pebble checkpoint", zap.Error(err))
	}

	dirSize := dirSizeBytes(checkpointDir)

	stopc, donec := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(donec)
		var sendRateBytes int64 = 100 * 1024 * 1024
		warningTimeout := time.Duration(int64((float64(dirSize) / float64(sendRateBytes)) * float64(time.Second)))
		if warningTimeout < minSnapshotWarningTimeout {
			warningTimeout = minSnapshotWarningTimeout
		}
		start := time.Now()
		ticker := time.NewTicker(warningTimeout)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				b.lg.Warn(
					"snapshotting taking too long to transfer",
					zap.Duration("taking", time.Since(start)),
					zap.Int64("bytes", dirSize),
					zap.String("size", humanize.Bytes(uint64(dirSize))),
				)
			case <-stopc:
				snapshotTransferSec.Observe(time.Since(start).Seconds())
				return
			}
		}
	}()

	return &pebbleSnapshot{
		checkpointDir: checkpointDir,
		db:            b,
		stopc:         stopc,
		donec:         donec,
		size:          dirSize,
	}
}

func (s *pebbleSnapshot) Size() int64 {
	return s.size
}

func (s *pebbleSnapshot) WriteTo(w io.Writer) (n int64, err error) {
	tw := tar.NewWriter(w)
	defer tw.Close()

	err = filepath.Walk(s.checkpointDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		relPath, err := filepath.Rel(s.checkpointDir, path)
		if err != nil {
			return err
		}

		header, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		header.Name = relPath

		if err := tw.WriteHeader(header); err != nil {
			return err
		}

		if info.IsDir() {
			return nil
		}

		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()

		written, err := io.Copy(tw, f)
		n += written
		return err
	})

	return n, err
}

func (s *pebbleSnapshot) Close() error {
	close(s.stopc)
	<-s.donec
	return os.RemoveAll(filepath.Dir(s.checkpointDir))
}

func dirSizeBytes(path string) int64 {
	var size int64
	filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			size += info.Size()
		}
		return nil
	})
	return size
}
