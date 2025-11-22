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

package snap

import (
	"errors"
	"sync"

	"github.com/coreos/etcd/raft"
	"github.com/coreos/etcd/raft/raftpb"
)

var (
	ErrNoSnapshotMemory = errors.New("snap: no available snapshot in memory")
)

// MemorySnapshotter is an in-memory implementation of Snapshotter that stores snapshots in memory.
type MemorySnapshotter struct {
	mu        sync.Mutex
	snapshots []raftpb.Snapshot
}

// NewMemorySnapshotter creates a new in-memory snapshotter.
func NewMemorySnapshotter() *MemorySnapshotter {
	return &MemorySnapshotter{
		snapshots: make([]raftpb.Snapshot, 0),
	}
}

// SaveSnap saves the snapshot to memory.
func (s *MemorySnapshotter) SaveSnap(snapshot raftpb.Snapshot) error {
	if raft.IsEmptySnap(snapshot) {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Store snapshot in memory
	s.snapshots = append(s.snapshots, snapshot)

	// Keep only the most recent snapshot to avoid unbounded memory growth
	if len(s.snapshots) > 1 {
		s.snapshots = s.snapshots[len(s.snapshots)-1:]
	}

	return nil
}

// Load loads the most recent snapshot from memory.
func (s *MemorySnapshotter) Load() (*raftpb.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.snapshots) == 0 {
		return nil, ErrNoSnapshotMemory
	}

	// Return the most recent snapshot
	snap := s.snapshots[len(s.snapshots)-1]
	return &snap, nil
}

// DBFilePath returns an error since there are no files in memory mode.
func (s *MemorySnapshotter) DBFilePath(index uint64) (string, error) {
	return "", errors.New("DBFilePath not supported in memory mode")
}

