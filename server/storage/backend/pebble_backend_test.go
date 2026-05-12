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

package backend_test

import (
	"archive/tar"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/storage/backend"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

func TestPebbleBackendClose(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)

	done := make(chan struct{}, 1)
	go func() {
		err := b.Close()
		if err != nil {
			t.Errorf("close error = %v, want nil", err)
		}
		done <- struct{}{}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Errorf("failed to close database in 10s")
	}
}

func TestPebbleBackendSnapshot(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()
	b.ForceCommit()

	// Write snapshot (tar of pebble checkpoint) to a temp file
	f, err := os.CreateTemp(t.TempDir(), "etcd_backend_test")
	if err != nil {
		t.Fatal(err)
	}
	snap := b.Snapshot()
	defer func() { assert.NoError(t, snap.Close()) }()
	if _, err := snap.WriteTo(f); err != nil {
		t.Fatal(err)
	}
	require.NoError(t, f.Close())

	// Extract the tar to a pebble directory and open as new pebble backend
	pebbleDir := f.Name() + ".pebble"
	require.NoError(t, extractTarFile(f.Name(), pebbleDir))

	bcfg := backend.DefaultBackendConfig(zaptest.NewLogger(t))
	bcfg.Path = f.Name()
	bcfg.BatchInterval = time.Hour
	bcfg.BatchLimit = 10000
	bcfg.BackendEngine = backend.BackendEnginePebble
	nb := backend.New(bcfg)
	defer betesting.Close(t, nb)

	// Create the bucket (re-registers from persisted codec mapping)
	newTx := nb.BatchTx()
	newTx.Lock()
	newTx.UnsafeCreateBucket(schema.Test)
	ks, _ := newTx.UnsafeRange(schema.Test, []byte("foo"), []byte("goo"), 0)
	newTx.Unlock()
	if len(ks) != 1 {
		t.Errorf("len(kvs) = %d, want 1", len(ks))
	}
}

func TestPebbleBackendRestartReadsPersistedMembershipBuckets(t *testing.T) {
	b, path := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)

	member := &membership.Member{
		ID: types.ID(0x1),
		RaftAttributes: membership.RaftAttributes{
			PeerURLs: []string{"http://127.0.0.1:2380"},
		},
		Attributes: membership.Attributes{
			Name:       "node1",
			ClientURLs: []string{"http://127.0.0.1:2379"},
		},
	}
	value, err := json.Marshal(member)
	require.NoError(t, err)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Members)
	tx.UnsafePut(schema.Members, schema.BackendMemberKey(member.ID), value)
	tx.Unlock()
	b.ForceCommit()
	require.NoError(t, b.Close())

	bcfg := backend.DefaultBackendConfig(zaptest.NewLogger(t))
	bcfg.Path = path
	bcfg.BatchInterval = time.Hour
	bcfg.BatchLimit = 10000
	bcfg.BackendEngine = backend.BackendEnginePebble
	nb := backend.New(bcfg)
	defer betesting.Close(t, nb)

	require.Contains(t, backend.PebblePersistedPrefixesForTest(nb), string(schema.Members.Name()))

	rtx := nb.ReadTx()
	rtx.RLock()
	defer rtx.RUnlock()

	var gotKeys [][]byte
	err = rtx.UnsafeForEach(schema.Members, func(k, v []byte) error {
		keyCopy := append([]byte(nil), k...)
		gotKeys = append(gotKeys, keyCopy)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, gotKeys, 1)
	require.Equal(t, schema.BackendMemberKey(member.ID), gotKeys[0])
}

func TestPebbleBackendReadTxExactLookupMissAfterRestart(t *testing.T) {
	b, path := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Cluster)
	tx.UnsafePut(schema.Cluster, schema.ClusterClusterVersionKeyName, []byte("3.7.0"))
	tx.Unlock()
	b.ForceCommit()
	require.NoError(t, b.Close())

	bcfg := backend.DefaultBackendConfig(zaptest.NewLogger(t))
	bcfg.Path = path
	bcfg.BatchInterval = time.Hour
	bcfg.BatchLimit = 10000
	bcfg.BackendEngine = backend.BackendEnginePebble
	nb := backend.New(bcfg)
	defer betesting.Close(t, nb)

	rtx := nb.ReadTx()
	rtx.RLock()
	defer rtx.RUnlock()

	keys, vals := rtx.UnsafeRange(schema.Cluster, schema.ClusterDowngradeKeyName, nil, 0)
	require.Len(t, keys, 0)
	require.Len(t, vals, 0)
}

func TestPebbleBackendBatchIntervalCommit(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Nanosecond, 10000)
	defer betesting.Close(t, b)

	pc := backend.CommitsForTest(b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()

	for i := 0; i < 10; i++ {
		if backend.CommitsForTest(b) >= pc+1 {
			break
		}
		time.Sleep(time.Duration(i*100) * time.Millisecond)
	}

	// Verify data is readable through ReadTx
	rtx := b.ReadTx()
	rtx.RLock()
	ks, vs := rtx.UnsafeRange(schema.Test, []byte("foo"), nil, 0)
	rtx.RUnlock()
	if len(ks) != 1 || string(vs[0]) != "bar" {
		t.Errorf("expected foo=bar, got ks=%v, vs=%v", ks, vs)
	}
}

func TestPebbleBackendUnlockWritesBackWithoutImmediateCommit(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	pc := backend.CommitsForTest(b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()

	require.Equal(t, pc, backend.CommitsForTest(b))

	rtx := b.ReadTx()
	rtx.RLock()
	defer rtx.RUnlock()

	ks, vs := rtx.UnsafeRange(schema.Test, []byte("foo"), nil, 0)
	require.Len(t, ks, 1)
	require.Len(t, vs, 1)
	require.Equal(t, []byte("bar"), vs[0])
}

func TestPebbleBackendWriteback(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Key)
	tx.UnsafePut(schema.Key, []byte("abc"), []byte("bar"))
	tx.UnsafePut(schema.Key, []byte("def"), []byte("baz"))
	tx.UnsafePut(schema.Key, []byte("overwrite"), []byte("1"))
	tx.Unlock()

	tx.Lock()
	tx.UnsafePut(schema.Key, []byte("overwrite"), []byte("2"))
	tx.Unlock()

	keys := []struct {
		key   []byte
		end   []byte
		limit int64

		wkey [][]byte
		wval [][]byte
	}{
		{
			key:  []byte("abc"),
			end:  nil,
			wkey: [][]byte{[]byte("abc")},
			wval: [][]byte{[]byte("bar")},
		},
		{
			key:  []byte("abc"),
			end:  []byte("def"),
			wkey: [][]byte{[]byte("abc")},
			wval: [][]byte{[]byte("bar")},
		},
		{
			key:  []byte("abc"),
			end:  []byte("deg"),
			wkey: [][]byte{[]byte("abc"), []byte("def")},
			wval: [][]byte{[]byte("bar"), []byte("baz")},
		},
		{
			key:   []byte("abc"),
			end:   []byte("\xff"),
			limit: 1,
			wkey:  [][]byte{[]byte("abc")},
			wval:  [][]byte{[]byte("bar")},
		},
		{
			key:  []byte("abc"),
			end:  []byte("\xff"),
			wkey: [][]byte{[]byte("abc"), []byte("def"), []byte("overwrite")},
			wval: [][]byte{[]byte("bar"), []byte("baz"), []byte("2")},
		},
	}
	rtx := b.ReadTx()
	for i, tt := range keys {
		func() {
			rtx.RLock()
			defer rtx.RUnlock()
			k, v := rtx.UnsafeRange(schema.Key, tt.key, tt.end, tt.limit)
			if !reflect.DeepEqual(tt.wkey, k) || !reflect.DeepEqual(tt.wval, v) {
				t.Errorf("#%d: want k=%+v, v=%+v; got k=%+v, v=%+v", i, tt.wkey, tt.wval, k, v)
			}
		}()
	}
}

func TestPebbleConcurrentReadTx(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	wtx1 := b.BatchTx()
	wtx1.Lock()
	wtx1.UnsafeCreateBucket(schema.Key)
	wtx1.UnsafePut(schema.Key, []byte("abc"), []byte("ABC"))
	wtx1.UnsafePut(schema.Key, []byte("overwrite"), []byte("1"))
	wtx1.Unlock()

	wtx2 := b.BatchTx()
	wtx2.Lock()
	wtx2.UnsafePut(schema.Key, []byte("def"), []byte("DEF"))
	wtx2.UnsafePut(schema.Key, []byte("overwrite"), []byte("2"))
	wtx2.Unlock()

	rtx := b.ConcurrentReadTx()
	rtx.RLock()
	k, v := rtx.UnsafeRange(schema.Key, []byte("abc"), []byte("\xff"), 0)
	rtx.RUnlock()
	wKey := [][]byte{[]byte("abc"), []byte("def"), []byte("overwrite")}
	wVal := [][]byte{[]byte("ABC"), []byte("DEF"), []byte("2")}
	if !reflect.DeepEqual(wKey, k) || !reflect.DeepEqual(wVal, v) {
		t.Errorf("want k=%+v, v=%+v; got k=%+v, v=%+v", wKey, wVal, k, v)
	}
}

func TestPebbleBackendWritebackForEach(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Key)
	for i := 0; i < 5; i++ {
		k := []byte(fmt.Sprintf("%04d", i))
		tx.UnsafePut(schema.Key, k, []byte("bar"))
	}
	tx.Unlock()

	b.ForceCommit()

	tx.Lock()
	for i := 5; i < 20; i++ {
		k := []byte(fmt.Sprintf("%04d", i))
		tx.UnsafePut(schema.Key, k, []byte("bar"))
	}
	tx.Unlock()

	seq := ""
	getSeq := func(k, v []byte) error {
		seq += string(k)
		return nil
	}
	rtx := b.ReadTx()
	rtx.RLock()
	require.NoError(t, rtx.UnsafeForEach(schema.Key, getSeq))
	rtx.RUnlock()

	partialSeq := seq

	seq = ""
	b.ForceCommit()

	tx.Lock()
	require.NoError(t, tx.UnsafeForEach(schema.Key, getSeq))
	tx.Unlock()

	if seq != partialSeq {
		t.Fatalf("expected %q, got %q", seq, partialSeq)
	}
}

func TestPebbleBackendDefrag(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	for i := 0; i < 100; i++ {
		tx.UnsafePut(schema.Test, []byte(fmt.Sprintf("foo_%d", i)), []byte("bar"))
	}
	tx.Unlock()
	b.ForceCommit()

	// remove some keys
	tx = b.BatchTx()
	tx.Lock()
	for i := 0; i < 50; i++ {
		tx.UnsafeDelete(schema.Test, []byte(fmt.Sprintf("foo_%d", i)))
	}
	tx.Unlock()
	b.ForceCommit()

	oh, err := b.Hash(nil)
	if err != nil {
		t.Fatal(err)
	}

	err = b.Defrag()
	if err != nil {
		t.Fatal(err)
	}

	nh, err := b.Hash(nil)
	if err != nil {
		t.Fatal(err)
	}
	if oh != nh {
		t.Errorf("hash = %v, want %v", nh, oh)
	}

	// try put more keys after defrag
	tx = b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("more"), []byte("bar"))
	tx.Unlock()
	b.ForceCommit()
}

func extractTarFile(tarPath, destDir string) error {
	f, err := os.Open(tarPath)
	if err != nil {
		return err
	}
	defer f.Close()

	tr := tar.NewReader(f)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		target := filepath.Join(destDir, header.Name)

		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			outFile, err := os.Create(target)
			if err != nil {
				return err
			}
			if _, err := io.Copy(outFile, tr); err != nil {
				outFile.Close()
				return err
			}
			outFile.Close()
		}
	}
	return nil
}
