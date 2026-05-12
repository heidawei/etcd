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
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"go.etcd.io/etcd/server/v3/storage/backend"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

func TestPebbleBatchTxPut(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()

	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	v := []byte("bar")
	tx.UnsafePut(schema.Test, []byte("foo"), v)
	tx.Unlock()

	for k := 0; k < 2; k++ {
		tx.Lock()
		_, gv := tx.UnsafeRange(schema.Test, []byte("foo"), nil, 0)
		tx.Unlock()
		if !reflect.DeepEqual(gv[0], v) {
			t.Errorf("v = %s, want %s", gv[0], v)
		}
		tx.Commit()
	}
}

func TestPebbleBatchTxRange(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	defer tx.Unlock()

	tx.UnsafeCreateBucket(schema.Test)
	allKeys := [][]byte{[]byte("foo"), []byte("foo1"), []byte("foo2")}
	allVals := [][]byte{[]byte("bar"), []byte("bar1"), []byte("bar2")}
	for i := range allKeys {
		tx.UnsafePut(schema.Test, allKeys[i], allVals[i])
	}

	tests := []struct {
		key    []byte
		endKey []byte
		limit  int64

		wkeys [][]byte
		wvals [][]byte
	}{
		{[]byte("foo"), nil, 0, allKeys[:1], allVals[:1]},
		{[]byte("doo"), nil, 0, nil, nil},
		{[]byte("foo"), []byte("foo1"), 0, allKeys[:1], allVals[:1]},
		{[]byte("foo"), []byte("foo3"), 0, allKeys, allVals},
		{[]byte("goo"), []byte("goo3"), 0, nil, nil},
		{[]byte("foo"), []byte("foo3"), 1, allKeys[:1], allVals[:1]},
		{[]byte("foo"), []byte("foo3"), 4, allKeys, allVals},
	}
	for i, tt := range tests {
		keys, vals := tx.UnsafeRange(schema.Test, tt.key, tt.endKey, tt.limit)
		if !reflect.DeepEqual(keys, tt.wkeys) {
			t.Errorf("#%d: keys = %+v, want %+v", i, keys, tt.wkeys)
		}
		if !reflect.DeepEqual(vals, tt.wvals) {
			t.Errorf("#%d: vals = %+v, want %+v", i, vals, tt.wvals)
		}
	}
}

func TestPebbleBatchTxDelete(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.UnsafeDelete(schema.Test, []byte("foo"))
	tx.Unlock()

	for k := 0; k < 2; k++ {
		tx.Lock()
		ks, _ := tx.UnsafeRange(schema.Test, []byte("foo"), nil, 0)
		tx.Unlock()
		if len(ks) != 0 {
			t.Errorf("keys on foo = %v, want nil", ks)
		}
		tx.Commit()
	}
}

func TestPebbleBatchTxCommit(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()

	tx.Commit()

	// Verify data is readable through ReadTx after commit
	rtx := b.ReadTx()
	rtx.RLock()
	ks, vs := rtx.UnsafeRange(schema.Test, []byte("foo"), nil, 0)
	rtx.RUnlock()
	if len(ks) != 1 || string(vs[0]) != "bar" {
		t.Errorf("expected foo=bar after commit, got ks=%v, vs=%v", ks, vs)
	}
}

func TestPebbleBatchTxLockOutsideApplySerializesWithCommit(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.LockOutsideApply()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))

	var wg sync.WaitGroup
	started := make(chan struct{})
	done := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		close(started)
		tx.Commit()
		close(done)
	}()

	<-started
	select {
	case <-done:
		t.Fatal("commit completed while LockOutsideApply still held the transaction")
	case <-time.After(50 * time.Millisecond):
	}

	tx.Unlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("commit did not complete after Unlock released the transaction")
	}
	wg.Wait()
}

func TestPebbleBatchTxBatchLimitCommit(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 1)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()

	// batch limit commit should have been triggered
	rtx := b.ReadTx()
	rtx.RLock()
	ks, vs := rtx.UnsafeRange(schema.Test, []byte("foo"), nil, 0)
	rtx.RUnlock()
	if len(ks) != 1 || string(vs[0]) != "bar" {
		t.Errorf("expected foo=bar after batch limit commit, got ks=%v, vs=%v", ks, vs)
	}
}

func TestPebbleRangeAfterDeleteBucketMatch(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()
	tx.Commit()

	pebbleCheckForEach(t, b.BatchTx(), b.ReadTx(), [][]byte{[]byte("foo")}, [][]byte{[]byte("bar")})

	tx.Lock()
	tx.UnsafeDeleteBucket(schema.Test)
	tx.Unlock()

	pebbleCheckForEach(t, b.BatchTx(), b.ReadTx(), nil, nil)
}

func TestPebbleRangeAfterDeleteMatch(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()
	tx.Commit()

	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo"), nil, 0)
	pebbleCheckForEach(t, b.BatchTx(), b.ReadTx(), [][]byte{[]byte("foo")}, [][]byte{[]byte("bar")})

	tx.Lock()
	tx.UnsafeDelete(schema.Test, []byte("foo"))
	tx.Unlock()

	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo"), nil, 0)
	pebbleCheckForEach(t, b.BatchTx(), b.ReadTx(), nil, nil)
}

func TestPebbleRangeAfterUnorderedKeyWriteMatch(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo5"), []byte("bar5"))
	tx.UnsafePut(schema.Test, []byte("foo2"), []byte("bar2"))
	tx.UnsafePut(schema.Test, []byte("foo1"), []byte("bar1"))
	tx.UnsafePut(schema.Test, []byte("foo3"), []byte("bar3"))
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.UnsafePut(schema.Test, []byte("foo4"), []byte("bar4"))
	tx.Unlock()

	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo"), nil, 1)
}

func TestPebbleRangeAfterAlternatingBucketWriteMatch(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Key)
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafeSeqPut(schema.Key, []byte("key1"), []byte("val1"))
	tx.Unlock()

	tx.Lock()
	tx.UnsafeSeqPut(schema.Key, []byte("key2"), []byte("val2"))
	tx.Unlock()
	tx.Commit()
	tx.Commit()

	tx.Lock()
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar"))
	tx.Unlock()
	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Key, []byte("key"), []byte("key5"), 100)
	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo"), []byte("foo3"), 1)
}

func TestPebbleRangeAfterOverwriteMatch(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar2"))
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar0"))
	tx.UnsafePut(schema.Test, []byte("foo1"), []byte("bar10"))
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar1"))
	tx.UnsafePut(schema.Test, []byte("foo1"), []byte("bar11"))
	tx.Unlock()

	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo"), []byte("foo3"), 1)
	pebbleCheckForEach(t, b.BatchTx(), b.ReadTx(), [][]byte{[]byte("foo"), []byte("foo1")}, [][]byte{[]byte("bar1"), []byte("bar11")})
}

func TestPebbleRangeAfterOverwriteAndDeleteMatch(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar2"))
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar0"))
	tx.UnsafePut(schema.Test, []byte("foo1"), []byte("bar10"))
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar1"))
	tx.UnsafePut(schema.Test, []byte("foo1"), []byte("bar11"))
	tx.Unlock()

	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo"), nil, 0)
	pebbleCheckForEach(t, b.BatchTx(), b.ReadTx(), [][]byte{[]byte("foo"), []byte("foo1")}, [][]byte{[]byte("bar1"), []byte("bar11")})

	tx.Lock()
	tx.UnsafePut(schema.Test, []byte("foo"), []byte("bar3"))
	tx.UnsafeDelete(schema.Test, []byte("foo1"))
	tx.Unlock()

	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo"), nil, 0)
	pebbleCheckRangeResponseMatch(t, b.BatchTx(), b.ReadTx(), schema.Test, []byte("foo1"), nil, 0)
	pebbleCheckForEach(t, b.BatchTx(), b.ReadTx(), [][]byte{[]byte("foo")}, [][]byte{[]byte("bar3")})
}

func pebbleCheckRangeResponseMatch(t *testing.T, tx backend.BatchTx, rtx backend.ReadTx, bucket backend.Bucket, key, endKey []byte, limit int64) {
	t.Helper()
	tx.Lock()
	ks1, vs1 := tx.UnsafeRange(bucket, key, endKey, limit)
	tx.Unlock()

	rtx.RLock()
	ks2, vs2 := rtx.UnsafeRange(bucket, key, endKey, limit)
	rtx.RUnlock()

	if diff := cmp.Diff(ks1, ks2); diff != "" {
		t.Errorf("keys on read and batch transaction doesn't match, diff: %s", diff)
	}
	if diff := cmp.Diff(vs1, vs2); diff != "" {
		t.Errorf("values on read and batch transaction doesn't match, diff: %s", diff)
	}
}

func pebbleCheckForEach(t *testing.T, tx backend.BatchTx, rtx backend.ReadTx, expectedKeys, expectedValues [][]byte) {
	t.Helper()
	tx.Lock()
	pebbleCheckUnsafeForEach(t, tx, expectedKeys, expectedValues)
	tx.Unlock()

	rtx.RLock()
	pebbleCheckUnsafeForEach(t, rtx, expectedKeys, expectedValues)
	rtx.RUnlock()
}

func pebbleCheckUnsafeForEach(t *testing.T, tx backend.UnsafeReader, expectedKeys, expectedValues [][]byte) {
	t.Helper()
	var ks, vs [][]byte
	tx.UnsafeForEach(schema.Test, func(k, v []byte) error {
		ks = append(ks, k)
		vs = append(vs, v)
		return nil
	})

	if diff := cmp.Diff(ks, expectedKeys); diff != "" {
		t.Errorf("keys on transaction doesn't match expected, diff: %s", diff)
	}
	if diff := cmp.Diff(vs, expectedValues); diff != "" {
		t.Errorf("values on transaction doesn't match expected, diff: %s", diff)
	}
}

func TestPebbleMultiBucket(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Key)
	tx.UnsafeCreateBucket(schema.Meta)
	tx.UnsafeCreateBucket(schema.Lease)
	tx.Unlock()

	tx.Lock()
	tx.UnsafeSeqPut(schema.Key, []byte("key1"), []byte("val1"))
	tx.UnsafePut(schema.Meta, []byte("meta1"), []byte("mval1"))
	tx.UnsafePut(schema.Lease, []byte("lease1"), []byte("lval1"))
	tx.Unlock()

	// Verify data is isolated between buckets
	tx.Lock()
	ks, _ := tx.UnsafeRange(schema.Key, []byte("key1"), nil, 0)
	tx.Unlock()
	if len(ks) != 1 {
		t.Errorf("expected 1 key in Key bucket, got %d", len(ks))
	}

	tx.Lock()
	ks, _ = tx.UnsafeRange(schema.Meta, []byte("meta1"), nil, 0)
	tx.Unlock()
	if len(ks) != 1 {
		t.Errorf("expected 1 key in Meta bucket, got %d", len(ks))
	}

	tx.Lock()
	ks, _ = tx.UnsafeRange(schema.Lease, []byte("lease1"), nil, 0)
	tx.Unlock()
	if len(ks) != 1 {
		t.Errorf("expected 1 key in Lease bucket, got %d", len(ks))
	}
}

func TestPebbleForEach(t *testing.T) {
	b, _ := betesting.NewTmpPebbleBackend(t, time.Hour, 10000)
	defer betesting.Close(t, b)

	tx := b.BatchTx()
	tx.Lock()
	tx.UnsafeCreateBucket(schema.Test)
	for i := 0; i < 10; i++ {
		tx.UnsafePut(schema.Test, []byte(fmt.Sprintf("key%d", i)), []byte(fmt.Sprintf("val%d", i)))
	}
	tx.Unlock()

	// Verify ForEach through BatchTx
	var count int
	tx.Lock()
	tx.UnsafeForEach(schema.Test, func(k, v []byte) error {
		count++
		return nil
	})
	tx.Unlock()
	if count != 10 {
		t.Errorf("expected 10 keys from ForEach, got %d", count)
	}

	// Verify ForEach through ReadTx
	count = 0
	rtx := b.ReadTx()
	rtx.RLock()
	rtx.UnsafeForEach(schema.Test, func(k, v []byte) error {
		count++
		return nil
	})
	rtx.RUnlock()
	if count != 10 {
		t.Errorf("expected 10 keys from ReadTx ForEach, got %d", count)
	}
}
