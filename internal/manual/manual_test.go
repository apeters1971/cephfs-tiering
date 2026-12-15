package manual

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
	"cephfs-tiering/internal/store/memstore"
)

func info() fsys.Info {
	return fsys.Info{Size: 10, ModTime: time.Unix(50, 0), Inode: 7, Dev: 1, Mode: 0o644}
}

func TestQueueDemoteAndPromote(t *testing.T) {
	st := memstore.New()
	ctx := context.Background()
	seen := time.Unix(10, 0)
	key, err := Queue(ctx, st, "/mnt/a", 1, info(), record.TargetCold, "", seen)
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := st.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateHot || got.Target != record.TargetCold || !got.Force || !got.Manual {
		t.Fatalf("demote %#v", got)
	}
	if _, err := Queue(ctx, st, "/mnt/a", 1, info(), record.TargetHot, "performance", seen); err != nil {
		t.Fatal(err)
	}
	raw, _, err = st.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err = record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StatePromote || got.Target != record.TargetHot || got.Tier != "cold" {
		t.Fatalf("promote %#v", got)
	}
}

func TestQueueRefusesInProgress(t *testing.T) {
	st := memstore.New()
	ctx := context.Background()
	rec := record.File{Path: "/mnt/a", Dev: 1, Inode: 7, State: record.StateClaimed, Owner: "gw1"}
	buf, err := rec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(ctx, record.FileKey(1, 7), buf); err != nil {
		t.Fatal(err)
	}
	_, err = Queue(ctx, st, "/mnt/a", 1, info(), "hot", "performance", time.Now())
	if !errors.Is(err, ErrInProgress) {
		t.Fatal(err)
	}
}

func TestQueueRejectsTarget(t *testing.T) {
	_, err := Queue(context.Background(), memstore.New(), "/mnt/a", 1, info(), "nope", "", time.Now())
	if !errors.Is(err, ErrTarget) {
		t.Fatal(err)
	}
	dir := info()
	dir.Mode = os.ModeDir
	_, err = Queue(context.Background(), memstore.New(), "/mnt/a", 1, dir, "cold", "", time.Now())
	if err == nil || errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
}
