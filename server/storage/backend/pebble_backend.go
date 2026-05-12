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
	"context"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"go.uber.org/zap"
)

type pebbleBackend struct {
	// 64-bit aligned fields for atomic operations
	size      int64
	sizeInUse int64
	commits   int64

	mu sync.RWMutex
	db *pebble.DB

	batchInterval time.Duration
	batchLimit    int
	batchTx       *pebbleBatchTx
	readTx        *pebbleReadTx

	codec          keyCodec
	createdBuckets map[BucketID]Bucket
	bucketMu       sync.RWMutex

	// persistedPrefixes maps bucket name to prefix for prefixes loaded from Pebble.
	persistedPrefixes map[string]byte

	unsafeNoFsync bool

	stopc chan struct{}
	donec chan struct{}

	hooks                     Hooks
	txPostLockInsideApplyHook func()
	lg                        *zap.Logger
}

func newPebbleBackend(bcfg BackendConfig) *pebbleBackend {
	if bcfg.Logger == nil {
		bcfg.Logger = zap.NewNop()
	}

	pebbleDir := bcfg.Path + ".pebble"
	if err := os.MkdirAll(pebbleDir, 0o755); err != nil {
		bcfg.Logger.Panic("failed to create pebble data directory",
			zap.String("path", pebbleDir), zap.Error(err))
	}

	opts := &pebble.Options{
		FormatMajorVersion: pebble.FormatNewest,
		DisableWAL:         false,
	}

	db, err := pebble.Open(pebbleDir, opts)
	if err != nil {
		bcfg.Logger.Panic("failed to open pebble database",
			zap.String("path", pebbleDir), zap.Error(err))
	}

	codec := newKeyCodec()
	persisted, err := LoadCodecFromDB(db)
	if err != nil {
		db.Close()
		bcfg.Logger.Panic("failed to load codec mapping from pebble",
			zap.String("path", pebbleDir), zap.Error(err))
	}

	b := &pebbleBackend{
		db:                db,
		batchInterval:     bcfg.BatchInterval,
		batchLimit:        bcfg.BatchLimit,
		codec:             *codec,
		createdBuckets:    make(map[BucketID]Bucket),
		persistedPrefixes: persisted,
		unsafeNoFsync:     bcfg.UnsafeNoFsync,
		readTx: &pebbleReadTx{
			backend: nil, // set below
			buf: txReadBuffer{
				txBuffer: txBuffer{buckets: make(map[BucketID]*bucketBuffer)},
			},
		},
		stopc: make(chan struct{}),
		donec: make(chan struct{}),
		lg:    bcfg.Logger,
	}
	b.readTx.backend = b

	b.batchTx = newPebbleBatchTx(b)
	b.hooks = bcfg.Hooks

	b.updateSize()
	go b.run()
	return b
}

func (b *pebbleBackend) ReadTx() ReadTx {
	return b.readTx
}

func (b *pebbleBackend) BatchTx() BatchTx {
	return b.batchTx
}

func (b *pebbleBackend) ConcurrentReadTx() ReadTx {
	b.readTx.RLock()
	defer b.readTx.RUnlock()

	buf := b.readTx.buf.unsafeCopy()
	return &pebbleConcurrentReadTx{
		backend: b,
		buf:     buf,
		snap:    b.db.NewSnapshot(),
	}
}

func (b *pebbleBackend) Snapshot() Snapshot {
	b.batchTx.Commit()
	b.mu.RLock()
	defer b.mu.RUnlock()
	return newPebbleSnapshot(b)
}

func (b *pebbleBackend) Hash(ignores func(bucketName, keyName []byte) bool) (uint32, error) {
	h := crc32.New(crc32.MakeTable(crc32.Castagnoli))

	b.mu.RLock()
	defer b.mu.RUnlock()

	snap := b.db.NewSnapshot()
	defer snap.Close()

	for _, bucket := range b.getCreatedBuckets() {
		bucketName := bucket.Name()
		lower, upper := b.codec.BucketPrefixRange(bucket)

		iter, err := snap.NewIter(&pebble.IterOptions{
			LowerBound: lower,
			UpperBound: upper,
		})
		if err != nil {
			return 0, err
		}

		h.Write(bucketName)
		for valid := iter.First(); valid; valid = iter.Next() {
			_, userKey := b.codec.Decode(iter.Key())
			val := iter.Value()
			if ignores != nil && !ignores(bucketName, userKey) {
				h.Write(userKey)
				h.Write(val)
			}
		}
		iter.Close()
	}

	return h.Sum32(), nil
}

func (b *pebbleBackend) Size() int64 {
	return atomic.LoadInt64(&b.size)
}

func (b *pebbleBackend) SizeInUse() int64 {
	return atomic.LoadInt64(&b.sizeInUse)
}

func (b *pebbleBackend) OpenReadTxN() int64 {
	return 0
}

func (b *pebbleBackend) ForceCommit() {
	b.batchTx.Commit()
}

func (b *pebbleBackend) Defrag() error {
	b.lg.Info("defragmenting pebble backend (triggering compaction)")
	now := time.Now()
	isDefragActive.Set(1)
	defer isDefragActive.Set(0)

	if err := b.db.Compact(context.Background(), []byte{0x00}, []byte{0xFF}, true); err != nil {
		return fmt.Errorf("failed to compact pebble: %w", err)
	}

	took := time.Since(now)
	defragSec.Observe(took.Seconds())
	b.updateSize()

	b.lg.Info("finished defragmenting pebble backend",
		zap.Duration("took", took),
		zap.Int64("size", b.Size()),
	)
	return nil
}

func (b *pebbleBackend) Close() error {
	close(b.stopc)
	<-b.donec
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.db.Close()
}

func (b *pebbleBackend) SetTxPostLockInsideApplyHook(hook func()) {
	b.batchTx.Lock()
	defer b.batchTx.Unlock()
	b.txPostLockInsideApplyHook = hook
}

func (b *pebbleBackend) run() {
	defer close(b.donec)
	t := time.NewTimer(b.batchInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-b.stopc:
			b.batchTx.CommitAndStop()
			return
		}
		if b.batchTx.safePending() != 0 {
			b.batchTx.Commit()
		}
		t.Reset(b.batchInterval)
	}
}

func (b *pebbleBackend) updateSize() {
	metrics := b.db.Metrics()
	totalSize := int64(metrics.DiskSpaceUsage())
	liveSize := metrics.Total().TablesSize
	atomic.StoreInt64(&b.size, totalSize)
	atomic.StoreInt64(&b.sizeInUse, liveSize)
}

func (b *pebbleBackend) isBucketCreated(id BucketID) bool {
	b.bucketMu.RLock()
	defer b.bucketMu.RUnlock()
	_, ok := b.createdBuckets[id]
	return ok
}

// ensureBucketLoaded restores a persisted bucket mapping into the in-memory
// registry without creating a new bucket on disk.
func (b *pebbleBackend) ensureBucketLoaded(bucket Bucket) bool {
	b.bucketMu.Lock()
	defer b.bucketMu.Unlock()

	if _, ok := b.createdBuckets[bucket.ID()]; ok {
		return true
	}

	prefix, ok := b.persistedPrefixes[string(bucket.Name())]
	if !ok {
		return false
	}

	b.createdBuckets[bucket.ID()] = bucket
	b.codec.RegisterWithPrefix(bucket, prefix)
	return true
}

// registerBucket registers a bucket with the codec and marks it as created.
// If the bucket already has a persisted prefix mapping, that prefix is reused.
// Otherwise, a new prefix is assigned and persisted to Pebble.
func (b *pebbleBackend) registerBucket(bucket Bucket) {
	b.bucketMu.Lock()
	defer b.bucketMu.Unlock()
	if _, ok := b.createdBuckets[bucket.ID()]; ok {
		return
	}
	b.createdBuckets[bucket.ID()] = bucket

	bucketName := string(bucket.Name())
	if prefix, ok := b.persistedPrefixes[bucketName]; ok {
		b.codec.RegisterWithPrefix(bucket, prefix)
	} else {
		b.codec.Register(bucket)
		prefix := b.codec.BucketPrefix(bucket)[0]
		if err := WriteCodecEntry(b.batchTx.batch, bucket.Name(), prefix); err != nil {
			b.lg.Fatal("failed to persist codec entry", zap.String("bucket", bucketName), zap.Error(err))
		}
		b.persistedPrefixes[bucketName] = prefix
	}
}

func (b *pebbleBackend) unregisterBucket(id BucketID) {
	b.bucketMu.Lock()
	defer b.bucketMu.Unlock()
	delete(b.createdBuckets, id)
}

func (b *pebbleBackend) getCreatedBuckets() []Bucket {
	b.bucketMu.RLock()
	defer b.bucketMu.RUnlock()
	buckets := make([]Bucket, 0, len(b.createdBuckets))
	for _, bucket := range b.createdBuckets {
		buckets = append(buckets, bucket)
	}
	return buckets
}

// PebbleDBPath returns the Pebble data directory path for the given backend path.
func PebbleDBPath(backendPath string) string {
	return backendPath + ".pebble"
}
