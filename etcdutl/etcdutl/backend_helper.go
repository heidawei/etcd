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

package etcdutl

import (
	"fmt"
	"path/filepath"
	"strings"

	"go.uber.org/zap"

	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/backend"
	"go.etcd.io/etcd/server/v3/storage/datadir"
)

func resolveBackendArg(path string) (string, backend.BackendEngine, string) {
	basePath := path
	switch {
	case strings.HasSuffix(path, ".pebble"):
		basePath = strings.TrimSuffix(path, ".pebble")
	case !strings.HasSuffix(path, "db"):
		basePath = filepath.Join(datadir.ToSnapDir(path), "db")
	}
	engine := backend.DetectBackendEngine(basePath)
	return basePath, engine, backend.DataPath(basePath, engine)
}

func openBackendFromArg(lg *zap.Logger, path string, opts ...backend.BackendConfigOption) (backend.Backend, string, backend.BackendEngine, error) {
	basePath, engine, dataPath := resolveBackendArg(path)
	if !fileutil.Exist(dataPath) {
		return nil, dataPath, engine, fmt.Errorf("backend data path does not exist: %s", dataPath)
	}
	be := backend.NewDefaultBackendForEngine(lg, basePath, engine, opts...)
	return be, dataPath, engine, nil
}
