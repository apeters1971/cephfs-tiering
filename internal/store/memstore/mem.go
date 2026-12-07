// Package memstore is an in-process Store for tests and single-node dry runs.
package memstore

import (
	"context"
	"strings"
	"sync"

	"cephfs-tiering/internal/store"
)

type entry struct {
	val []byte
	rev uint64
}

// Store is a mutex-backed revisioned map.
type Store struct {
	mu   sync.Mutex
	data map[string]entry
	next uint64
}

func New() *Store {
	return &Store{data: make(map[string]entry)}
}

func (s *Store) Create(_ context.Context, key string, val []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data[key]; ok {
		return 0, store.ErrConflict
	}
	return s.putLocked(key, val), nil
}

func (s *Store) Put(_ context.Context, key string, val []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(key, val), nil
}

func (s *Store) putLocked(key string, val []byte) uint64 {
	s.next++
	cp := append([]byte(nil), val...)
	s.data[key] = entry{val: cp, rev: s.next}
	return s.next
}

func (s *Store) Get(_ context.Context, key string) ([]byte, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok {
		return nil, 0, store.ErrNotFound
	}
	return append([]byte(nil), e.val...), e.rev, nil
}

func (s *Store) CAS(_ context.Context, key string, val []byte, rev uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	if !ok || e.rev != rev {
		return 0, store.ErrConflict
	}
	return s.putLocked(key, val), nil
}

func (s *Store) List(_ context.Context, prefix string) ([]store.KV, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.KV
	for k, e := range s.data {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		out = append(out, store.KV{Key: k, Value: append([]byte(nil), e.val...), Rev: e.rev})
	}
	return out, nil
}
