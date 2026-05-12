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
	"fmt"
	"sync"

	"github.com/cockroachdb/pebble/v2"
)

// metadataPrefix is reserved for internal metadata (e.g. codec mapping).
// It is never assigned to any user bucket.
const metadataPrefix = byte(0x00)

// keyCodec maps between (bucket, userKey) pairs and Pebble flat KV space.
//
// Pebble key layout: [prefix_byte] [user_key]
//
// prefix_byte is assigned dynamically as buckets are registered, starting at 0x01.
// This guarantees:
//   - All keys within a bucket are contiguous in the flat key space
//   - Different buckets never overlap
//   - Prefix 0x00 is reserved (sentinel for "before all real data")
type keyCodec struct {
	mu         sync.RWMutex
	idToPrefix map[BucketID]byte
	prefixToID map[byte]BucketID
	nextPrefix byte
}

func newKeyCodec() *keyCodec {
	return &keyCodec{
		idToPrefix: make(map[BucketID]byte),
		prefixToID: make(map[byte]BucketID),
		nextPrefix: 0x01,
	}
}

// Register adds a bucket to the codec, assigning it a unique prefix byte.
// If the bucket is already registered, this is a no-op.
func (kc *keyCodec) Register(bucket Bucket) {
	kc.mu.Lock()
	defer kc.mu.Unlock()
	if _, exists := kc.idToPrefix[bucket.ID()]; !exists {
		kc.idToPrefix[bucket.ID()] = kc.nextPrefix
		kc.prefixToID[kc.nextPrefix] = bucket.ID()
		kc.nextPrefix++
	}
}

// RegisterWithPrefix registers a bucket with a specific prefix byte.
// Used when restoring persisted codec mappings.
func (kc *keyCodec) RegisterWithPrefix(bucket Bucket, prefix byte) {
	kc.mu.Lock()
	defer kc.mu.Unlock()
	if _, exists := kc.idToPrefix[bucket.ID()]; !exists {
		kc.idToPrefix[bucket.ID()] = prefix
		kc.prefixToID[prefix] = bucket.ID()
		if prefix >= kc.nextPrefix {
			kc.nextPrefix = prefix + 1
		}
	}
}

// LoadCodecFromDB scans Pebble for persisted codec entries and returns
// a map of bucket name → prefix byte.
func LoadCodecFromDB(db *pebble.DB) (map[string]byte, error) {
	nameToPrefix := make(map[string]byte)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{metadataPrefix},
		UpperBound: []byte{metadataPrefix + 1},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to scan pebble codec: %w", err)
	}
	defer iter.Close()

	for valid := iter.First(); valid; valid = iter.Next() {
		bucketName := string(iter.Key()[1:]) // skip metadata prefix byte
		prefix := iter.Value()[0]
		nameToPrefix[bucketName] = prefix
	}
	return nameToPrefix, nil
}

// WriteCodecEntry persists a codec mapping entry to the given batch.
func WriteCodecEntry(batch *pebble.Batch, bucketName []byte, prefix byte) error {
	key := make([]byte, 1+len(bucketName))
	key[0] = metadataPrefix
	copy(key[1:], bucketName)
	return batch.Set(key, []byte{prefix}, nil)
}

// Encode prepends the bucket's prefix byte to the user key.
func (kc *keyCodec) Encode(bucket Bucket, key []byte) []byte {
	prefix := kc.idToPrefix[bucket.ID()]
	encoded := make([]byte, 1+len(key))
	encoded[0] = prefix
	copy(encoded[1:], key)
	return encoded
}

// Decode splits a Pebble key into its prefix byte and user key.
func (kc *keyCodec) Decode(pebbleKey []byte) (prefix byte, userKey []byte) {
	return pebbleKey[0], pebbleKey[1:]
}

// BucketPrefix returns the 1-byte prefix for the given bucket.
func (kc *keyCodec) BucketPrefix(bucket Bucket) []byte {
	return []byte{kc.idToPrefix[bucket.ID()]}
}

// BucketPrefixRange returns [lower, upper) for iterating all keys in a bucket.
func (kc *keyCodec) BucketPrefixRange(bucket Bucket) (lower, upper []byte) {
	prefix := kc.idToPrefix[bucket.ID()]
	return []byte{prefix}, []byte{prefix + 1}
}

// PrefixToBucketID returns the BucketID for the given prefix byte.
func (kc *keyCodec) PrefixToBucketID(prefix byte) (BucketID, bool) {
	id, ok := kc.prefixToID[prefix]
	return id, ok
}

// EncodeRange encodes [key, endKey) into Pebble key space for a given bucket.
// If endKey is nil, only the lower bound is set.
func (kc *keyCodec) EncodeRange(bucket Bucket, key, endKey []byte) (lower, upper []byte) {
	lower = kc.Encode(bucket, key)
	if len(endKey) == 0 {
		upper = nil
	} else {
		upper = kc.Encode(bucket, endKey)
	}
	return lower, upper
}
