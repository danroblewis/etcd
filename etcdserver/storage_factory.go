// Copyright 2015 The etcd Authors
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

package etcdserver

import (
	"github.com/coreos/etcd/pkg/fileutil"
	"github.com/coreos/etcd/snap"
	"github.com/coreos/etcd/wal"
	"github.com/coreos/etcd/wal/walpb"
)

// StorageFactory encapsulates the creation of storage components based on configuration.
// This centralizes the decision logic between disk-based and in-memory implementations.
type StorageFactory struct {
	cfg ServerConfig
}

// NewStorageFactory creates a new StorageFactory from the given configuration.
func NewStorageFactory(cfg ServerConfig) *StorageFactory {
	return &StorageFactory{cfg: cfg}
}

// CreateWAL creates a WAL instance. Returns (*wal.WAL, nil) for disk mode or (nil, *wal.MemoryWAL) for in-memory mode.
func (f *StorageFactory) CreateWAL(metadata []byte) (*wal.WAL, *wal.MemoryWAL, error) {
	if f.cfg.InMemoryOnly {
		return nil, wal.CreateMemoryWAL(metadata), nil
	}
	w, err := wal.Create(f.cfg.WALDir(), metadata)
	return w, nil, err
}

// OpenWAL opens a WAL instance. Returns (*wal.WAL, nil) for disk mode or (nil, *wal.MemoryWAL) for in-memory mode.
func (f *StorageFactory) OpenWAL(snap walpb.Snapshot) (*wal.WAL, *wal.MemoryWAL, error) {
	if f.cfg.InMemoryOnly {
		return nil, wal.OpenMemoryWAL(snap), nil
	}
	w, err := wal.Open(f.cfg.WALDir(), snap)
	return w, nil, err
}

// CreateSnapshotter creates a Snapshotter instance.
// Returns (*snap.Snapshotter, nil) for disk mode or (nil, *snap.MemorySnapshotter) for in-memory mode.
func (f *StorageFactory) CreateSnapshotter() (*snap.Snapshotter, *snap.MemorySnapshotter) {
	if f.cfg.InMemoryOnly {
		return nil, snap.NewMemorySnapshotter()
	}
	return snap.New(f.cfg.SnapDir()), nil
}

// WALExists checks if a WAL exists.
func (f *StorageFactory) WALExists() bool {
	if f.cfg.InMemoryOnly {
		return false
	}
	return wal.Exist(f.cfg.WALDir())
}

// EnsureDataDirectories creates necessary directories if not in in-memory mode.
func (f *StorageFactory) EnsureDataDirectories() error {
	if f.cfg.InMemoryOnly {
		return nil
	}
	if err := fileutil.TouchDirAll(f.cfg.DataDir); err != nil {
		return err
	}
	if err := fileutil.TouchDirAll(f.cfg.SnapDir()); err != nil {
		return err
	}
	return nil
}

// EnsureMemberDirectory creates the member directory if not in in-memory mode.
func (f *StorageFactory) EnsureMemberDirectory() error {
	if f.cfg.InMemoryOnly {
		return nil
	}
	return fileutil.TouchDirAll(f.cfg.MemberDir())
}

// IsInMemory returns whether the factory is configured for in-memory mode.
func (f *StorageFactory) IsInMemory() bool {
	return f.cfg.InMemoryOnly
}

