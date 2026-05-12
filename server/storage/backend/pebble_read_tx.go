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

	"github.com/cockroachdb/pebble/v2"
)

type pebbleReader interface {
	NewIter(*pebble.IterOptions) (*pebble.Iterator, error)
}

// pebbleReadTx provides read access to the Pebble backend. Uncommitted writes
// are served from the read buffer, while committed state comes from a fresh
// Pebble snapshot taken for each call.
type pebbleReadTx struct {
	backend *pebbleBackend
	mu      sync.RWMutex
	buf     txReadBuffer
}

func (rt *pebbleReadTx) Lock()    { rt.mu.Lock() }
func (rt *pebbleReadTx) Unlock()  { rt.mu.Unlock() }
func (rt *pebbleReadTx) RLock()   { rt.mu.RLock() }
func (rt *pebbleReadTx) RUnlock() { rt.mu.RUnlock() }

func (rt *pebbleReadTx) UnsafeRange(bucket Bucket, key, endKey []byte, limit int64) ([][]byte, [][]byte) {
	if !rt.backend.isBucketCreated(bucket.ID()) && !rt.backend.ensureBucketLoaded(bucket) {
		return nil, nil
	}
	snap := rt.backend.db.NewSnapshot()
	defer snap.Close()
	return rt.unsafeRangeReader(rt.buf, snap, bucket, key, endKey, limit)
}

func (rt *pebbleReadTx) UnsafeForEach(bucket Bucket, visitor func(k, v []byte) error) error {
	if !rt.backend.isBucketCreated(bucket.ID()) && !rt.backend.ensureBucketLoaded(bucket) {
		return nil
	}
	snap := rt.backend.db.NewSnapshot()
	defer snap.Close()
	return rt.unsafeForEachReader(rt.buf, snap, bucket, visitor)
}

func (rt *pebbleReadTx) unsafeRangeReader(buf txReadBuffer, reader pebbleReader, bucket Bucket, key, endKey []byte, limit int64) ([][]byte, [][]byte) {
	if endKey == nil {
		limit = 1
	}
	if limit <= 0 {
		limit = math.MaxInt64
	}
	if limit > 1 && !bucket.IsSafeRangeBucket() {
		panic("do not use unsafeRange on non-keys bucket")
	}

	keys, vals := buf.Range(bucket, key, endKey, limit)
	if int64(len(keys)) == limit {
		return keys, vals
	}

	lower, upper := rt.backend.codec.EncodeRange(bucket, key, endKey)
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return keys, vals
	}
	defer iter.Close()

	pebbleKeys, pebbleVals := unsafeRangePebbleIter(rt.backend, iter, key, endKey, limit-int64(len(keys)))
	return append(pebbleKeys, keys...), append(pebbleVals, vals...)
}

func (rt *pebbleReadTx) unsafeForEachReader(buf txReadBuffer, reader pebbleReader, bucket Bucket, visitor func(k, v []byte) error) error {
	dups := make(map[string]struct{})
	if err := buf.ForEach(bucket, func(k, v []byte) error {
		dups[string(k)] = struct{}{}
		return nil
	}); err != nil {
		return err
	}

	lower, upper := rt.backend.codec.BucketPrefixRange(bucket)
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	for valid := iter.First(); valid; valid = iter.Next() {
		_, userKey := rt.backend.codec.Decode(iter.Key())
		if _, ok := dups[string(userKey)]; ok {
			continue
		}
		val := iter.Value()
		if err := visitor(userKey, val); err != nil {
			return err
		}
	}
	return buf.ForEach(bucket, visitor)
}

// pebbleConcurrentReadTx provides a stable concurrent read view backed by a
// buffer copy and a Pebble snapshot captured at creation time.
type pebbleConcurrentReadTx struct {
	backend *pebbleBackend
	buf     txReadBuffer
	snap    *pebble.Snapshot
	once    sync.Once
}

func (rt *pebbleConcurrentReadTx) RLock() {}

func (rt *pebbleConcurrentReadTx) RUnlock() {
	rt.once.Do(func() {
		if rt.snap != nil {
			rt.snap.Close()
		}
	})
}

func (rt *pebbleConcurrentReadTx) UnsafeRange(bucket Bucket, key, endKey []byte, limit int64) ([][]byte, [][]byte) {
	if !rt.backend.isBucketCreated(bucket.ID()) && !rt.backend.ensureBucketLoaded(bucket) {
		return nil, nil
	}
	return rt.backend.readTx.unsafeRangeReader(rt.buf, rt.snap, bucket, key, endKey, limit)
}

func (rt *pebbleConcurrentReadTx) UnsafeForEach(bucket Bucket, visitor func(k, v []byte) error) error {
	if !rt.backend.isBucketCreated(bucket.ID()) && !rt.backend.ensureBucketLoaded(bucket) {
		return nil
	}
	return rt.backend.readTx.unsafeForEachReader(rt.buf, rt.snap, bucket, visitor)
}

func unsafeRangePebbleIter(backend *pebbleBackend, iter *pebble.Iterator, key, endKey []byte, limit int64) ([][]byte, [][]byte) {
	var keys [][]byte
	var vals [][]byte

	if endKey == nil {
		if valid := iter.First(); valid {
			_, userKey := backend.codec.Decode(iter.Key())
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
		_, userKey := backend.codec.Decode(iter.Key())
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
