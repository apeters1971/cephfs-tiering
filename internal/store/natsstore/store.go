// Package natsstore is a JetStream KV bucket shared by the gateway processes.
package natsstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"cephfs-tiering/internal/store"
)

// Store is one JetStream KV bucket.
type Store struct {
	kv jetstream.KeyValue
}

// Bind opens an existing tiering bucket. Status and enqueue use this so they
// do not try to recreate the stream.
func Bind(ctx context.Context, nc *nats.Conn) (*Store, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	kv, err := js.KeyValue(ctx, "tiering")
	if err != nil {
		return nil, err
	}
	return &Store{kv: kv}, nil
}

// Open connects to an existing NATS server and opens the tiering bucket.
// replicas is the JetStream replica count (1, or 3 when at least three
// gateways are configured). memory selects in-process storage for tests.
func Open(ctx context.Context, nc *nats.Conn, replicas int, memory bool) (*Store, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	storage := jetstream.FileStorage
	if memory {
		storage = jetstream.MemoryStorage
	}
	if replicas < 1 {
		replicas = 1
	}
	cfg := jetstream.KeyValueConfig{
		Bucket:   "tiering",
		History:  1,
		Storage:  storage,
		Replicas: replicas,
	}
	var kv jetstream.KeyValue
	deadline := time.Now().Add(30 * time.Second)
	for {
		kv, err = js.CreateOrUpdateKeyValue(ctx, cfg)
		if err == nil {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("jetstream kv: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return &Store{kv: kv}, nil
}

func (s *Store) Create(ctx context.Context, key string, val []byte) (uint64, error) {
	rev, err := s.kv.Create(ctx, key, val)
	return rev, mapErr(err)
}

func (s *Store) Put(ctx context.Context, key string, val []byte) (uint64, error) {
	rev, err := s.kv.Put(ctx, key, val)
	return rev, mapErr(err)
}

func (s *Store) Get(ctx context.Context, key string) ([]byte, uint64, error) {
	e, err := s.kv.Get(ctx, key)
	if err != nil {
		return nil, 0, mapErr(err)
	}
	return append([]byte(nil), e.Value()...), e.Revision(), nil
}

func (s *Store) CAS(ctx context.Context, key string, val []byte, rev uint64) (uint64, error) {
	next, err := s.kv.Update(ctx, key, val, rev)
	return next, mapErr(err)
}

func (s *Store) List(ctx context.Context, prefix string) ([]store.KV, error) {
	var (
		lister jetstream.KeyLister
		err    error
	)
	if prefix == "" {
		lister, err = s.kv.ListKeys(ctx)
	} else {
		lister, err = s.kv.ListKeysFiltered(ctx, prefix+">")
	}
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, mapErr(err)
	}
	defer lister.Stop()
	var out []store.KV
	for key := range lister.Keys() {
		val, rev, err := s.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, store.KV{Key: key, Value: val, Rev: rev})
	}
	return out, nil
}

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
		return store.ErrNotFound
	}
	if errors.Is(err, jetstream.ErrKeyExists) {
		return fmt.Errorf("%w: %v", store.ErrConflict, err)
	}
	// A restart can ask for a key before the stream leader is elected.
	// The server answers at once with no responders. That is transient.
	if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, nats.ErrTimeout) {
		return fmt.Errorf("%w: %v", store.ErrUnavailable, err)
	}
	return err
}
