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
	"os"
	"strings"
)

// BackendEngine identifies the storage engine to use for the backend.
type BackendEngine string

const (
	BackendEngineBBolt  BackendEngine = "bbolt"
	BackendEnginePebble BackendEngine = "pebble"
)

// DataPath returns the filesystem path that stores backend data for the
// selected engine.
func DataPath(backendPath string, engine BackendEngine) string {
	if engine == BackendEnginePebble {
		return PebbleDBPath(backendPath)
	}
	return backendPath
}

// DetectBackendEngine infers the backend engine from the on-disk layout rooted
// at backendPath. It defaults to bbolt when no Pebble data directory exists.
func DetectBackendEngine(backendPath string) BackendEngine {
	if strings.HasSuffix(backendPath, ".pebble") {
		return BackendEnginePebble
	}
	if _, err := os.Stat(PebbleDBPath(backendPath)); err == nil {
		return BackendEnginePebble
	}
	return BackendEngineBBolt
}
