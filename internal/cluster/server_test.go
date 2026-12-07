package cluster

import (
	"context"
	"errors"
	"testing"

	"cephfs-tiering/internal/store"
)

func TestEmbeddedKV(t *testing.T) {
	ctx := context.Background()
	r, err := Start(ctx, Options{
		NodeID:   "gw1",
		Listen:   "127.0.0.1",
		Port:     -1,
		StoreDir: t.TempDir(),
		Memory:   true,
		Quiet:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rev, err := r.Store.Create(ctx, "file.1.2", []byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Store.Create(ctx, "file.1.2", []byte("b")); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("create again: %v", err)
	}
	next, err := r.Store.CAS(ctx, "file.1.2", []byte("c"), rev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Store.CAS(ctx, "file.1.2", []byte("d"), rev); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale cas: %v", err)
	}
	got, gotRev, err := r.Store.Get(ctx, "file.1.2")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "c" || gotRev != next {
		t.Fatalf("got %q rev %d", got, gotRev)
	}
	list, err := r.Store.List(ctx, "file.")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Key != "file.1.2" {
		t.Fatalf("list %+v", list)
	}
}
