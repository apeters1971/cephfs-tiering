package migrate

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
	"cephfs-tiering/internal/store/memstore"
)

const (
	srcPath = "/mnt/data/a"
	tempDir = "/t"
	holdDir = "/h"
	payload = "hello-hot-data"
)

func setup(t *testing.T) (*fsys.Mem, *memstore.Store, record.File, Deps) {
	t.Helper()
	fs := fsys.NewMem()
	if err := fs.EnsureCold(tempDir, holdDir, "cold"); err != nil {
		t.Fatal(err)
	}
	fs.Seed(srcPath, 1, 7, []byte(payload))
	st := memstore.New()
	rec := record.File{
		Path:       srcPath,
		Dev:        1,
		Inode:      7,
		Size:       int64(len(payload)),
		State:      record.StateClaimed,
		Tier:       "hot",
		Owner:      "gw1",
		Fence:      "abc",
		LeaseUntil: time.Now().Add(time.Minute).UnixNano(),
	}
	buf, err := rec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(context.Background(), record.FileKey(1, 7), buf); err != nil {
		t.Fatal(err)
	}
	d := Deps{
		FS: fs, Store: st, Key: record.FileKey(1, 7),
		ColdPool: "cold", TempDir: tempDir, HoldDir: holdDir,
		StableWindow: time.Second, StableTries: 3,
		LeaseTTL: time.Minute, NodeID: "gw1",
		Sleep: func(time.Duration) {},
	}
	return fs, st, rec, d
}

func readAll(t *testing.T, fs *fsys.Mem, path string) string {
	t.Helper()
	rc, err := fs.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestDoPublishesColdFile(t *testing.T) {
	fs, st, rec, d := setup(t)
	out, _, err := Do(context.Background(), d, rec, 1)
	if err != nil {
		t.Fatal(err)
	}
	if out.State != record.StateCold || out.Tier != "cold" {
		t.Fatalf("record %+v", out)
	}
	if out.Inode == 7 {
		t.Fatal("inode was not replaced")
	}
	if readAll(t, fs, srcPath) != payload {
		t.Fatalf("bytes %q", readAll(t, fs, srcPath))
	}
	if fs.LayoutPool(srcPath) != "cold" {
		t.Fatalf("pool %q", fs.LayoutPool(srcPath))
	}
	if fs.Renames != 1 {
		t.Fatalf("renames %d", fs.Renames)
	}
	if _, err := fs.Stat(holdDir + "/abc.hold"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("hold still present: %v", err)
	}
	raw, _, err := st.Get(context.Background(), d.Key)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != record.StateCold || stored.Fence != "" {
		t.Fatalf("stored %+v", stored)
	}
}

func TestDoRollsBackWriteDuringRename(t *testing.T) {
	fs, _, rec, d := setup(t)
	fs.ArmRenameWrite()
	_, _, err := Do(context.Background(), d, rec, 1)
	if !errors.Is(err, ErrRaced) {
		t.Fatalf("err %v", err)
	}
	if got := readAll(t, fs, srcPath); got != payload+"X" {
		t.Fatalf("bytes %q", got)
	}
	info, err := fs.Stat(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Inode != 7 {
		t.Fatalf("inode %d", info.Inode)
	}
	if fs.Renames != 2 {
		t.Fatalf("renames %d", fs.Renames)
	}
}

func TestDoStopsWhenLeaseIsLost(t *testing.T) {
	fs, st, rec, d := setup(t)
	d.Store = failCAS{st}
	_, _, err := Do(context.Background(), d, rec, 1)
	if !errors.Is(err, ErrLostFence) {
		t.Fatalf("err %v", err)
	}
	if fs.Renames != 0 {
		t.Fatalf("renames %d", fs.Renames)
	}
	if readAll(t, fs, srcPath) != payload {
		t.Fatal("source changed")
	}
}

func TestDoAbortsWhenFreezeNeverSettles(t *testing.T) {
	fs, _, rec, d := setup(t)
	fs.OnStat(func(path string) {
		if path == srcPath {
			fs.Bump(path)
		}
	})
	_, _, err := Do(context.Background(), d, rec, 1)
	if !errors.Is(err, ErrUnstable) {
		t.Fatalf("err %v", err)
	}
	if fs.Renames != 0 {
		t.Fatalf("renames %d", fs.Renames)
	}
}

func TestDoSkipsSmallAndOpenFiles(t *testing.T) {
	fs, _, rec, d := setup(t)
	d.MinSize = 1 << 20
	_, _, err := Do(context.Background(), d, rec, 1)
	if !errors.Is(err, ErrSkip) {
		t.Fatalf("small: %v", err)
	}
	d.MinSize = 0
	d.Busy = func(context.Context, uint64, uint64) bool { return true }
	_, _, err = Do(context.Background(), d, rec, 1)
	if !errors.Is(err, ErrOpen) {
		t.Fatalf("open: %v", err)
	}
	if fs.Renames != 0 {
		t.Fatalf("renames %d", fs.Renames)
	}
}

func TestDoPromotesOntoHotPool(t *testing.T) {
	fs, st, rec, d := setup(t)
	rec.Target = record.TargetHot
	rec.Force = true
	buf, err := rec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	_, rev, err := st.Get(context.Background(), d.Key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CAS(context.Background(), d.Key, buf, rev); err != nil {
		t.Fatal(err)
	}
	d.Pool = "hot"
	d.MinSize = 1 << 20
	out, _, err := Do(context.Background(), d, rec, 1)
	if err != nil {
		t.Fatal(err)
	}
	if out.State != record.StatePromoted || out.Tier != "hot" {
		t.Fatalf("record %+v", out)
	}
	if fs.LayoutPool(srcPath) != "hot" {
		t.Fatalf("pool %q", fs.LayoutPool(srcPath))
	}
	if readAll(t, fs, srcPath) != payload {
		t.Fatal("bytes changed")
	}
}

func TestRecoverClearsFreezeWhenRenameDidNotHappen(t *testing.T) {
	fs, _, rec, _ := setup(t)
	if err := fs.Link(srcPath, holdDir+"/abc.hold"); err != nil {
		t.Fatal(err)
	}
	if err := fs.SetImmutable(srcPath, true); err != nil {
		t.Fatal(err)
	}
	rec.State = record.StateMigrating
	out, err := Recover(fs, tempDir, holdDir, rec)
	if err != nil {
		t.Fatal(err)
	}
	if out.State != record.StateHot || out.Fence != "" {
		t.Fatalf("%+v", out)
	}
	if _, err := fs.Stat(holdDir + "/abc.hold"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("hold: %v", err)
	}
}

type failCAS struct{ store.Store }

func (failCAS) CAS(context.Context, string, []byte, uint64) (uint64, error) {
	return 0, store.ErrConflict
}
