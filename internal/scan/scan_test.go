package scan

import (
	"context"
	"os"
	"testing"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store/memstore"
)

func TestWalkSkipsUnchangedRctime(t *testing.T) {
	fs := fsys.NewMem()
	fs.Mkdir("/mnt")
	fs.Mkdir("/mnt/data")
	fs.SetXattr("/mnt", RctimeXattr, "10.0")
	fs.SetXattr("/mnt/data", RctimeXattr, "10.0")
	fs.Seed("/mnt/data/a.dat", 1, 9, []byte("hello-hot-data"))
	fs.SetTimes("/mnt/data/a.dat", time.Unix(1, 0), time.Unix(1, 0))

	st := memstore.New()
	var got []string
	admit := func(path string, info fsys.Info) bool { return info.Size >= 4 }
	enqueue := func(path string, _ fsys.Info) { got = append(got, path) }
	if err := Walk(context.Background(), fs, st, "/mnt", "stamp", nil, admit, enqueue); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != "/mnt/data/a.dat" {
		t.Fatalf("first walk %#v", got)
	}
	if _, _, err := st.Get(context.Background(), record.ScanKey("/mnt")); err != nil {
		t.Fatal("root cursor", err)
	}

	got = nil
	if err := Walk(context.Background(), fs, st, "/mnt", "stamp", nil, admit, enqueue); err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("unchanged tree was walked: %#v", got)
	}

	fs.SetXattr("/mnt", RctimeXattr, "11.0")
	fs.SetXattr("/mnt/data", RctimeXattr, "11.0")
	fs.Seed("/mnt/data/b.dat", 1, 10, []byte("more-bytes"))
	got = nil
	if err := Walk(context.Background(), fs, st, "/mnt", "stamp", nil, admit, enqueue); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("changed tree queued %#v", got)
	}
}

func TestWalkDoesNotSaveCursorWhenRctimeMoves(t *testing.T) {
	fs := &flipRctime{Mem: fsys.NewMem()}
	fs.Mkdir("/mnt")
	fs.SetXattr("/mnt", RctimeXattr, "1.0")
	fs.Seed("/mnt/a.dat", 1, 3, []byte("abcdef"))
	st := memstore.New()
	err := Walk(context.Background(), fs, st, "/mnt", "stamp", nil,
		func(string, fsys.Info) bool { return true },
		func(string, fsys.Info) {})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Get(context.Background(), record.ScanKey("/mnt")); err != os.ErrNotExist && err == nil {
		t.Fatal("cursor saved across a moving rctime")
	}
}

func TestWalkHonorsSkipAndStamp(t *testing.T) {
	fs := fsys.NewMem()
	fs.Mkdir("/mnt")
	fs.Mkdir("/mnt/.tiering")
	fs.Seed("/mnt/.tiering/secret", 1, 4, []byte("nope"))
	fs.Seed("/mnt/keep.dat", 1, 5, []byte("yes-please"))
	fs.SetXattr("/mnt", RctimeXattr, "5.0")
	st := memstore.New()
	var got []string
	skip := func(path string) bool { return path == "/mnt/.tiering" }
	if err := Walk(context.Background(), fs, st, "/mnt", "one", skip,
		func(string, fsys.Info) bool { return true },
		func(path string, _ fsys.Info) { got = append(got, path) }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != "/mnt/keep.dat" {
		t.Fatalf("got %#v", got)
	}
	got = nil
	if err := Walk(context.Background(), fs, st, "/mnt", "two", skip,
		func(string, fsys.Info) bool { return true },
		func(path string, _ fsys.Info) { got = append(got, path) }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatal("a new policy stamp must walk again")
	}
}

// flipRctime returns a different rctime on every read, so the walk must
// refuse to store a cursor.
type flipRctime struct {
	*fsys.Mem
	n int
}

func (f *flipRctime) Xattr(path, name string) (string, error) {
	if name == RctimeXattr && path == "/mnt" {
		f.n++
		if f.n == 1 {
			return "1.0", nil
		}
		return "2.0", nil
	}
	return f.Mem.Xattr(path, name)
}
