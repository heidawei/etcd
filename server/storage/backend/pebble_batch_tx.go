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
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"go.uber.org/zap"
)

// pebbleBatchTx implements BatchTx using a Pebble IndexedBatch.
// Writes accumulate in the batch until Unlock or Commit flushes them and,
// unless stopped, swaps in a fresh batch for subsequent writes.
type pebbleBatchTx struct {
	mu sync.Mutex
	// commitMu protects commit() since pebble.Batch.Commit is not goroutine-safe.
	commitMu                sync.Mutex
	batch                   *pebble.Batch
	backend                 *pebbleBackend
	buf                     txWriteBuffer
	pendingDeleteOperations int
	pending                 atomic.Int64
}

func newPebbleBatchTx(backend *pebbleBackend) *pebbleBatchTx {
	return &pebbleBatchTx{
		backend: backend,
		batch:   backend.db.NewIndexedBatch(),
		buf: txWriteBuffer{
			txBuffer:   txBuffer{buckets: make(map[BucketID]*bucketBuffer)},
			bucket2seq: make(map[BucketID]bool),
		},
	}
}

func (t *pebbleBatchTx) Lock() {
	ValidateCalledInsideUnittest(t.backend.lg)
	t.mu.Lock()
}

func (t *pebbleBatchTx) LockInsideApply() {
	t.mu.Lock()
	if t.backend.txPostLockInsideApplyHook != nil {
		ValidateCalledInsideApply(t.backend.lg)
		t.backend.txPostLockInsideApplyHook()
	}
}

func (t *pebbleBatchTx) LockOutsideApply() {
	ValidateCalledOutSideApply(t.backend.lg)
	t.mu.Lock()
}

func (t *pebbleBatchTx) Unlock() {
	if t.pending.Load() > 0 {
		t.backend.readTx.Lock()
		t.buf.writeback(&t.backend.readTx.buf)
		t.backend.readTx.Unlock()

		// Mirror bbolt semantics: ordinary puts become visible through the read
		// buffer immediately, and the actual Pebble batch commit is amortized by
		// batchLimit/batchInterval. Deletes must still force a commit because
		// they are not represented in the read buffer.
		if t.pending.Load() >= int64(t.backend.batchLimit) || t.pendingDeleteOperations > 0 {
			t.commit(false)
		}
	}
	t.mu.Unlock()
}

func (t *pebbleBatchTx) UnsafeCreateBucket(bucket Bucket) {
	t.backend.registerBucket(bucket)
	t.pending.Add(1)
}

func (t *pebbleBatchTx) UnsafeDeleteBucket(bucket Bucket) {
	t.backend.unregisterBucket(bucket.ID())
	lower, upper := t.backend.codec.BucketPrefixRange(bucket)
	if err := t.batch.DeleteRange(lower, upper, nil); err != nil {
		t.backend.lg.Fatal(
			"failed to delete bucket range",
			zap.Stringer("bucket-name", bucket),
			zap.Error(err),
		)
	}
	t.pending.Add(1)
	t.pendingDeleteOperations++
}

func (t *pebbleBatchTx) UnsafePut(bucket Bucket, key []byte, value []byte) {
	t.unsafePut(bucket, key, value)
	t.buf.put(bucket, key, value)
}

func (t *pebbleBatchTx) UnsafeSeqPut(bucket Bucket, key []byte, value []byte) {
	t.unsafePut(bucket, key, value)
	t.buf.putSeq(bucket, key, value)
}

func (t *pebbleBatchTx) unsafePut(bucket Bucket, key []byte, value []byte) {
	encodedKey := t.backend.codec.Encode(bucket, key)
	if err := t.batch.Set(encodedKey, value, nil); err != nil {
		t.backend.lg.Fatal(
			"failed to write to pebble",
			zap.Stringer("bucket-name", bucket),
			zap.Error(err),
		)
	}
	t.pending.Add(1)
}

func (t *pebbleBatchTx) UnsafeRange(bucket Bucket, key, endKey []byte, limit int64) ([][]byte, [][]byte) {
	if !t.backend.isBucketCreated(bucket.ID()) {
		return nil, nil
	}

	lower, upper := t.backend.codec.EncodeRange(bucket, key, endKey)

	if limit <= 0 {
		limit = math.MaxInt64
	}

	iter, err := t.batch.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		t.backend.lg.Fatal("failed to create batch iterator", zap.Error(err))
	}
	defer iter.Close()

	var keys [][]byte
	var vals [][]byte

	if endKey == nil {
		if valid := iter.First(); valid {
			_, userKey := t.backend.codec.Decode(iter.Key())
			if string(userKey) == string(key) {
				keyCopy := make([]byte, len(userKey))
				copy(keyCopy, userKey)
				val := iter.Value()
				valCopy := make([]byte, len(val))
				copy(valCopy, val)
				keys = append(keys, keyCopy)
				vals = append(vals, valCopy)
			}
		}
		return keys, vals
	}

	for valid := iter.First(); valid; valid = iter.Next() {
		_, userKey := t.backend.codec.Decode(iter.Key())
		keyCopy := make([]byte, len(userKey))
		copy(keyCopy, userKey)

		val := iter.Value()
		valCopy := make([]byte, len(val))
		copy(valCopy, val)

		keys = append(keys, keyCopy)
		vals = append(vals, valCopy)

		if int64(len(keys)) >= limit {
			break
		}
	}
	return keys, vals
}

func (t *pebbleBatchTx) UnsafeDelete(bucket Bucket, key []byte) {
	encodedKey := t.backend.codec.Encode(bucket, key)
	if err := t.batch.Delete(encodedKey, nil); err != nil {
		t.backend.lg.Fatal(
			"failed to delete key",
			zap.Stringer("bucket-name", bucket),
			zap.Error(err),
		)
	}
	t.pending.Add(1)
	t.pendingDeleteOperations++
}

func (t *pebbleBatchTx) UnsafeForEach(bucket Bucket, visitor func(k, v []byte) error) error {
	if !t.backend.isBucketCreated(bucket.ID()) {
		return nil
	}
	lower, upper := t.backend.codec.BucketPrefixRange(bucket)

	iter, err := t.batch.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	for valid := iter.First(); valid; valid = iter.Next() {
		_, userKey := t.backend.codec.Decode(iter.Key())
		val := iter.Value()
		if err := visitor(userKey, val); err != nil {
			return err
		}
	}
	return nil
}

func (t *pebbleBatchTx) Commit() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.commit(false)
}

func (t *pebbleBatchTx) CommitAndStop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.commit(true)
}

func (t *pebbleBatchTx) safePending() int {
	return int(t.pending.Load())
}

func (t *pebbleBatchTx) commit(stop bool) {
	if t.batch == nil {
		return
	}

	t.commitMu.Lock()
	defer t.commitMu.Unlock()

	if t.pending.Load() == 0 && !stop {
		return
	}

	if t.backend.hooks != nil {
		t.backend.hooks.OnPreCommitUnsafe(t)
	}

	start := time.Now()
	writeOpts := pebble.Sync
	if t.backend.unsafeNoFsync {
		writeOpts = pebble.NoSync
	}
	if err := t.batch.Commit(writeOpts); err != nil {
		t.backend.lg.Fatal("failed to commit pebble batch", zap.Error(err))
	}
	t.backend.readTx.Lock()
	t.backend.readTx.buf.reset()
	t.backend.readTx.Unlock()
	commitSec.Observe(time.Since(start).Seconds())
	atomic.AddInt64(&t.backend.commits, 1)
	t.pending.Store(0)
	t.pendingDeleteOperations = 0

	if !stop {
		t.batch = t.backend.db.NewIndexedBatch()
	}
}
