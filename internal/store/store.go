// Package store is the distributed KV used by every gateway.
// Keys use dot-separated tokens so they are valid NATS JetStream KV names.
package store

import (
	"context"
	"errors"
)

var (
	ErrNotFound    = errors.New("not found")
	ErrConflict    = errors.New("conflict")
	ErrUnavailable = errors.New("unavailable")
)

type KV struct {
	Key   string
	Value []byte
	Rev   uint64
}

// Store is a revisioned key-value bucket.
// Create fails with ErrConflict if the key exists.
// CAS fails with ErrConflict if rev is not the current revision.
// Put overwrites whatever is there and is used for heartbeats.
type Store interface {
	Create(ctx context.Context, key string, val []byte) (uint64, error)
	Put(ctx context.Context, key string, val []byte) (uint64, error)
	Get(ctx context.Context, key string) ([]byte, uint64, error)
	CAS(ctx context.Context, key string, val []byte, rev uint64) (uint64, error)
	List(ctx context.Context, prefix string) ([]KV, error)
}
