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

package backend

import (
	"bytes"
	"hash/crc32"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coreos/pkg/capnslog"
)

var (
	memBackendplog = capnslog.NewPackageLogger("github.com/coreos/etcd", "mvcc/backend")
)

// memoryBackend is an in-memory implementation of Backend that stores all data in memory.
type memoryBackend struct {
	mu sync.RWMutex

	// buckets stores the actual data: bucket name -> key -> value
	buckets map[string]map[string][]byte

	// size and sizeInUse track the backend size
	size     int64
	sizeInUse int64
	commits  int64

	batchInterval time.Duration
	batchLimit    int
	batchTx       *memoryBatchTx
	readTx        *memoryReadTx

	stopc chan struct{}
	donec chan struct{}
}

// NewMemoryBackend creates a new in-memory backend.
func NewMemoryBackend(bcfg BackendConfig) Backend {
	b := &memoryBackend{
		buckets:       make(map[string]map[string][]byte),
		batchInterval: bcfg.BatchInterval,
		batchLimit:    bcfg.BatchLimit,
		stopc:        make(chan struct{}),
		donec:        make(chan struct{}),
	}
	b.readTx = newMemoryReadTx(b)
	b.batchTx = newMemoryBatchTx(b)
	go b.run()
	return b
}

func (b *memoryBackend) ReadTx() ReadTx {
	return b.readTx
}

func (b *memoryBackend) BatchTx() BatchTx {
	return b.batchTx
}

func (b *memoryBackend) Snapshot() Snapshot {
	b.batchTx.Commit()
	b.mu.RLock()
	defer b.mu.RUnlock()

	// Create a copy of all data for the snapshot
	snapshotData := make(map[string]map[string][]byte)
	for bucketName, bucket := range b.buckets {
		snapshotData[bucketName] = make(map[string][]byte)
		for k, v := range bucket {
			valCopy := make([]byte, len(v))
			copy(valCopy, v)
			snapshotData[bucketName][k] = valCopy
		}
	}

	return &memorySnapshot{
		data:  snapshotData,
		size:  atomic.LoadInt64(&b.size),
		stopc: make(chan struct{}),
		donec: make(chan struct{}),
	}
}

func (b *memoryBackend) Hash(ignores map[IgnoreKey]struct{}) (uint32, error) {
	h := crc32.New(crc32.MakeTable(crc32.Castagnoli))

	b.mu.RLock()
	defer b.mu.RUnlock()

	for bucketName, bucket := range b.buckets {
		bucketBytes := []byte(bucketName)
		h.Write(bucketBytes)
		for k, v := range bucket {
			ik := IgnoreKey{Bucket: bucketName, Key: k}
			if _, ok := ignores[ik]; !ok {
				h.Write([]byte(k))
				h.Write(v)
			}
		}
	}

	return h.Sum32(), nil
}

func (b *memoryBackend) Size() int64 {
	return atomic.LoadInt64(&b.size)
}

func (b *memoryBackend) SizeInUse() int64 {
	return atomic.LoadInt64(&b.sizeInUse)
}

func (b *memoryBackend) Defrag() error {
	// No-op for in-memory backend
	return nil
}

func (b *memoryBackend) ForceCommit() {
	b.batchTx.Commit()
}

func (b *memoryBackend) Close() error {
	close(b.stopc)
	<-b.donec
	return nil
}

func (b *memoryBackend) run() {
	defer close(b.donec)
	t := time.NewTimer(b.batchInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-b.stopc:
			b.batchTx.CommitAndStop()
			return
		}
		b.batchTx.Commit()
		t.Reset(b.batchInterval)
	}
}

func (b *memoryBackend) updateSize() {
	b.mu.RLock()
	var totalSize int64
	var sizeInUse int64
	for _, bucket := range b.buckets {
		for k, v := range bucket {
			totalSize += int64(len(k) + len(v))
			sizeInUse += int64(len(k) + len(v))
		}
	}
	b.mu.RUnlock()

	atomic.StoreInt64(&b.size, totalSize)
	atomic.StoreInt64(&b.sizeInUse, sizeInUse)
}

// memoryReadTx is an in-memory read transaction.
type memoryReadTx struct {
	mu      sync.RWMutex
	backend *memoryBackend
	buf     txReadBuffer
}

func newMemoryReadTx(b *memoryBackend) *memoryReadTx {
	return &memoryReadTx{
		backend: b,
		buf: txReadBuffer{
			txBuffer: txBuffer{make(map[string]*bucketBuffer)},
		},
	}
}

func (rt *memoryReadTx) Lock()   { rt.mu.RLock() }
func (rt *memoryReadTx) Unlock() { rt.mu.RUnlock() }

func (rt *memoryReadTx) UnsafeRange(bucketName, key, endKey []byte, limit int64) ([][]byte, [][]byte) {
	if endKey == nil {
		limit = 1
	}
	if limit <= 0 {
		limit = math.MaxInt64
	}
	if limit > 1 && !bytes.Equal(bucketName, safeRangeBucket) {
		panic("do not use unsafeRange on non-keys bucket")
	}

	// First check the buffer
	keys, vals := rt.buf.Range(bucketName, key, endKey, limit)
	if int64(len(keys)) == limit {
		return keys, vals
	}

	// Then check the backend
	rt.backend.mu.RLock()
	bucket, ok := rt.backend.buckets[string(bucketName)]
	rt.backend.mu.RUnlock()

	if !ok {
		return keys, vals
	}

	// Collect matching keys
	var resultKeys [][]byte
	var resultVals [][]byte
	for k, v := range bucket {
		keyBytes := []byte(k)
		if len(endKey) > 0 {
			if bytes.Compare(keyBytes, key) >= 0 && bytes.Compare(keyBytes, endKey) < 0 {
				resultKeys = append(resultKeys, keyBytes)
				valCopy := make([]byte, len(v))
				copy(valCopy, v)
				resultVals = append(resultVals, valCopy)
			}
		} else {
			if bytes.Equal(keyBytes, key) {
				resultKeys = append(resultKeys, keyBytes)
				valCopy := make([]byte, len(v))
				copy(valCopy, v)
				resultVals = append(resultVals, valCopy)
				break
			}
		}
		if int64(len(resultKeys)) >= limit-int64(len(keys)) {
			break
		}
	}

	return append(resultKeys, keys...), append(resultVals, vals...)
}

func (rt *memoryReadTx) UnsafeForEach(bucketName []byte, visitor func(k, v []byte) error) error {
	rt.backend.mu.RLock()
	bucket, ok := rt.backend.buckets[string(bucketName)]
	rt.backend.mu.RUnlock()

	if !ok {
		return rt.buf.ForEach(bucketName, visitor)
	}

	// Visit buffer first
	if err := rt.buf.ForEach(bucketName, visitor); err != nil {
		return err
	}

	// Then visit backend
	for k, v := range bucket {
		if err := visitor([]byte(k), v); err != nil {
			return err
		}
	}

	return nil
}

// memoryBatchTx is an in-memory batch transaction.
type memoryBatchTx struct {
	sync.Mutex
	backend *memoryBackend
	buf     txWriteBuffer
	pending int
}

func newMemoryBatchTx(b *memoryBackend) *memoryBatchTx {
	tx := &memoryBatchTx{
		backend: b,
		buf: txWriteBuffer{
			txBuffer: txBuffer{make(map[string]*bucketBuffer)},
			seq:      true,
		},
	}
	tx.Commit()
	return tx
}

func (t *memoryBatchTx) Lock()   { t.Mutex.Lock() }
func (t *memoryBatchTx) Unlock() { t.Mutex.Unlock() }

func (t *memoryBatchTx) UnsafeCreateBucket(name []byte) {
	t.backend.mu.Lock()
	if _, ok := t.backend.buckets[string(name)]; !ok {
		t.backend.buckets[string(name)] = make(map[string][]byte)
	}
	t.backend.mu.Unlock()
	t.pending++
}

func (t *memoryBatchTx) UnsafePut(bucketName []byte, key []byte, value []byte) {
	t.unsafePut(bucketName, key, value, false)
}

func (t *memoryBatchTx) UnsafeSeqPut(bucketName []byte, key []byte, value []byte) {
	t.unsafePut(bucketName, key, value, true)
}

func (t *memoryBatchTx) unsafePut(bucketName []byte, key []byte, value []byte, seq bool) {
	bucketNameStr := string(bucketName)
	t.backend.mu.Lock()
	bucket, ok := t.backend.buckets[bucketNameStr]
	if !ok {
		bucket = make(map[string][]byte)
		t.backend.buckets[bucketNameStr] = bucket
	}
	valCopy := make([]byte, len(value))
	copy(valCopy, value)
	bucket[string(key)] = valCopy
	t.backend.mu.Unlock()

	t.buf.put(bucketName, key, value)
	t.pending++
}

func (t *memoryBatchTx) UnsafeRange(bucketName, key, endKey []byte, limit int64) ([][]byte, [][]byte) {
	return t.buf.Range(bucketName, key, endKey, limit)
}

func (t *memoryBatchTx) UnsafeDelete(bucketName []byte, key []byte) {
	bucketNameStr := string(bucketName)
	t.backend.mu.Lock()
	if bucket, ok := t.backend.buckets[bucketNameStr]; ok {
		delete(bucket, string(key))
	}
	t.backend.mu.Unlock()
	t.pending++
}

func (t *memoryBatchTx) UnsafeForEach(bucketName []byte, visitor func(k, v []byte) error) error {
	return t.buf.ForEach(bucketName, visitor)
}

func (t *memoryBatchTx) Commit() {
	t.Lock()
	t.commit(false)
	t.Unlock()
}

func (t *memoryBatchTx) CommitAndStop() {
	t.Lock()
	t.commit(true)
	t.Unlock()
}

func (t *memoryBatchTx) commit(stop bool) {
	if t.pending == 0 && !stop {
		return
	}

	// Write back to read buffer
	t.backend.readTx.mu.Lock()
	t.buf.writeback(&t.backend.readTx.buf)
	t.backend.readTx.mu.Unlock()

	atomic.AddInt64(&t.backend.commits, 1)
	t.pending = 0
	t.buf.reset()

	t.backend.updateSize()
}

// memorySnapshot is an in-memory snapshot.
type memorySnapshot struct {
	data  map[string]map[string][]byte
	size  int64
	stopc chan struct{}
	donec chan struct{}
}

func (s *memorySnapshot) Size() int64 {
	return s.size
}

func (s *memorySnapshot) WriteTo(w io.Writer) (n int64, err error) {
	// This is a simplified implementation. In a real scenario, you might want
	// to serialize the data in a format compatible with BoltDB snapshots.
	// For now, we'll just return the size.
	return s.size, nil
}

func (s *memorySnapshot) Close() error {
	close(s.stopc)
	<-s.donec
	return nil
}

