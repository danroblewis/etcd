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

package wal

import (
	"sync"

	"github.com/coreos/etcd/raft"
	"github.com/coreos/etcd/raft/raftpb"
	"github.com/coreos/etcd/wal/walpb"

	"github.com/coreos/pkg/capnslog"
)

var (
	memWALplog = capnslog.NewPackageLogger("github.com/coreos/etcd", "wal")
)

// MemoryWAL is an in-memory implementation of WAL that stores all data in memory.
// It implements the same interface as WAL but performs no disk I/O.
type MemoryWAL struct {
	mu       sync.Mutex
	metadata []byte
	state    raftpb.HardState
	entries  []raftpb.Entry
	snapshot walpb.Snapshot
	enti     uint64
	closed   bool
}

// CreateMemoryWAL creates a new in-memory WAL ready for appending records.
func CreateMemoryWAL(metadata []byte) *MemoryWAL {
	return &MemoryWAL{
		metadata: metadata,
		entries:  make([]raftpb.Entry, 0),
	}
}

// OpenMemoryWAL opens an existing in-memory WAL at the given snapshot.
func OpenMemoryWAL(snap walpb.Snapshot) *MemoryWAL {
	return &MemoryWAL{
		entries:  make([]raftpb.Entry, 0),
		snapshot: snap,
	}
}

// Save saves the hard state and entries to memory.
func (w *MemoryWAL) Save(st raftpb.HardState, ents []raftpb.Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}

	// Update state if not empty
	if !raft.IsEmptyHardState(st) {
		w.state = st
	}

	// Append entries
	for i := range ents {
		w.entries = append(w.entries, ents[i])
		if ents[i].Index > w.enti {
			w.enti = ents[i].Index
		}
	}

	return nil
}

// SaveSnapshot saves the snapshot to memory.
func (w *MemoryWAL) SaveSnapshot(e walpb.Snapshot) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}

	w.snapshot = e
	if e.Index > w.enti {
		w.enti = e.Index
	}

	return nil
}

// ReadAll reads all records from the in-memory WAL.
func (w *MemoryWAL) ReadAll() (metadata []byte, state raftpb.HardState, ents []raftpb.Entry, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Filter entries after snapshot index
	filtered := make([]raftpb.Entry, 0)
	for _, e := range w.entries {
		if e.Index > w.snapshot.Index {
			filtered = append(filtered, e)
		}
	}

	return w.metadata, w.state, filtered, nil
}

// ReleaseLockTo is a no-op for in-memory WAL.
func (w *MemoryWAL) ReleaseLockTo(index uint64) error {
	return nil
}

// Close closes the in-memory WAL.
func (w *MemoryWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return nil
}

// Exist checks if a WAL exists. Always returns false for in-memory mode.
func ExistMemoryWAL(dirpath string) bool {
	return false
}

// Verify verifies the in-memory WAL. This is a no-op for in-memory WAL.
func (w *MemoryWAL) Verify(snap walpb.Snapshot) error {
	return nil
}

