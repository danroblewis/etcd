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
	"github.com/coreos/etcd/raft/raftpb"
	"github.com/coreos/etcd/snap"
	"github.com/coreos/etcd/wal"
	"github.com/coreos/etcd/wal/walpb"
)

// memoryStorage is an in-memory implementation of Storage that combines
// in-memory WAL and Snapshotter.
type memoryStorage struct {
	wal *wal.MemoryWAL
	snap *snap.MemorySnapshotter
}

// NewMemoryStorage creates a new in-memory storage.
func NewMemoryStorage(w *wal.MemoryWAL, s *snap.MemorySnapshotter) Storage {
	return &memoryStorage{
		wal:  w,
		snap: s,
	}
}

// Save saves the hard state and entries to in-memory storage.
func (st *memoryStorage) Save(st_ raftpb.HardState, ents []raftpb.Entry) error {
	return st.wal.Save(st_, ents)
}

// SaveSnap saves the snapshot to in-memory storage.
func (st *memoryStorage) SaveSnap(snap raftpb.Snapshot) error {
	walsnap := walpb.Snapshot{
		Index: snap.Metadata.Index,
		Term:  snap.Metadata.Term,
	}
	err := st.wal.SaveSnapshot(walsnap)
	if err != nil {
		return err
	}
	err = st.snap.SaveSnap(snap)
	if err != nil {
		return err
	}
	return st.wal.ReleaseLockTo(snap.Metadata.Index)
}

// Close closes the in-memory storage.
func (st *memoryStorage) Close() error {
	return st.wal.Close()
}

