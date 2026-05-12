// Copyright 2022 The etcd Authors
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
	"sync/atomic"

	bolt "go.etcd.io/bbolt"
)

func DbFromBackendForTest(b Backend) *bolt.DB {
	return b.(*backend).db
}

func DefragLimitForTest() int {
	return defragLimit
}

func CommitsForTest(b Backend) int64 {
	switch v := b.(type) {
	case *backend:
		return v.Commits()
	case *pebbleBackend:
		return atomic.LoadInt64(&v.commits)
	default:
		panic("unknown backend type")
	}
}

func PebblePersistedPrefixesForTest(b Backend) map[string]byte {
	pb, ok := b.(*pebbleBackend)
	if !ok {
		panic("backend is not pebble")
	}
	out := make(map[string]byte, len(pb.persistedPrefixes))
	for k, v := range pb.persistedPrefixes {
		out[k] = v
	}
	return out
}
