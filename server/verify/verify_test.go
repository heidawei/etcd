// Copyright 2026 The etcd Authors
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

package verify

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/server/v3/storage/backend"
	"go.etcd.io/etcd/server/v3/storage/datadir"
	"go.etcd.io/etcd/server/v3/storage/schema"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

func TestVerifyWithPebbleBackend(t *testing.T) {
	lg := zaptest.NewLogger(t)
	dataDir := t.TempDir()

	require.NoError(t, os.MkdirAll(datadir.ToSnapDir(dataDir), 0o700))
	require.NoError(t, os.MkdirAll(datadir.ToWALDir(dataDir), 0o700))

	w, err := wal.Create(lg, datadir.ToWALDir(dataDir), []byte("verify-pebble"))
	require.NoError(t, err)

	snap := walpb.Snapshot{
		Index: ptrUint64(5),
		Term:  ptrUint64(2),
		ConfState: &raftpb.ConfState{
			Voters: []uint64{1},
		},
	}
	require.NoError(t, w.SaveSnapshot(snap))
	require.NoError(t, w.Save(raftpb.HardState{Term: 2, Vote: 1, Commit: 5}, nil))
	require.NoError(t, w.Close())

	bcfg := backend.DefaultBackendConfig(lg)
	bcfg.Path = datadir.ToBackendFileName(dataDir)
	bcfg.BackendEngine = backend.BackendEnginePebble
	be := backend.New(bcfg)
	schema.CreateMetaBucket(be.BatchTx())
	schema.UnsafeUpdateConsistentIndex(be.BatchTx(), 5, 2)
	require.NoError(t, be.Close())

	err = Verify(Config{
		Logger:        lg,
		DataDir:       dataDir,
		BackendEngine: backend.BackendEnginePebble,
		ExactIndex:    true,
	})
	require.NoError(t, err)
}

func ptrUint64(v uint64) *uint64 {
	return &v
}
