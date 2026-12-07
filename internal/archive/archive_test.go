package archive

import (
	"bytes"
	"context"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store/memstore"
)

func TestRuleRequiresEveryConstraint(t *testing.T) {
	rule := Rule{
		MinBytes:  10,
		AccessAge: time.Hour,
		ModifyAge: time.Hour,
		Prefixes:  []string{"data/old"},
		Names:     []string{"log-"},
	}
	now := time.Unix(10_000, 0)
	old := now.Add(-2 * time.Hour)
	if !rule.Match("data/old/log-a", "log-a", 20, old, old, now) {
		t.Fatal("all constraints match")
	}
	if rule.Match("data/old/log-a", "log-a", 20, now, old, now) {
		t.Fatal("recent atime must exclude the file")
	}
	if rule.Match("data/new/log-a", "log-a", 20, old, old, now) {
		t.Fatal("prefix must match")
	}
	if (Rule{}).Match("a", "a", 1, old, old, now) {
		t.Fatal("an empty rule matches nothing")
	}
	if rule.Stamp() == (Rule{MinBytes: 11}).Stamp() {
		t.Fatal("stamp must follow the rule")
	}
}

func TestTaskShareSplitsTheClusterBudget(t *testing.T) {
	live := []string{"b", "a"}
	if TaskShare("a", live, 3, 4) != 2 {
		t.Fatalf("a got %d", TaskShare("a", live, 3, 4))
	}
	if TaskShare("b", live, 3, 4) != 1 {
		t.Fatalf("b got %d", TaskShare("b", live, 3, 4))
	}
	if TaskShare("a", live, 0, 2) != 2 {
		t.Fatal("no global budget uses the local cap")
	}
	if TaskShare("a", live, 10, 1) != 1 {
		t.Fatal("local cap clips the share")
	}
}

func TestRemoteKeepsTheNamespace(t *testing.T) {
	got, err := Remote("root://eos.example:1094", "/tape/fs", "/mnt/cephfs", "/mnt/cephfs/a/b.dat")
	if err != nil {
		t.Fatal(err)
	}
	want := "root://eos.example:1094//tape/fs/a/b.dat"
	if got != want {
		t.Fatalf("remote %s", got)
	}
}

type memTape struct {
	mu    sync.Mutex
	files map[string][]byte
}

func (m *memTape) Upload(_ context.Context, remote string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.files == nil {
		m.files = make(map[string][]byte)
	}
	m.files[remote] = b
	return nil
}

func (m *memTape) Download(_ context.Context, remote string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.files[remote]
	if !ok {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), b...))), nil
}

func TestSealAndRecall(t *testing.T) {
	fs := fsys.NewMem()
	const path = "/mnt/data/old.dat"
	fs.Seed(path, 1, 9, []byte("payload-bytes"))
	if err := fs.Chown(path, 10, 20); err != nil {
		t.Fatal(err)
	}
	if err := fs.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := fs.SetXattrBytes(path, "system.posix_acl_access", []byte("acl")); err != nil {
		t.Fatal(err)
	}
	if err := fs.SetXattr(path, XattrArchive, "1"); err != nil {
		t.Fatal(err)
	}
	st := memstore.New()
	rec := record.File{
		Path: path, Dev: 1, Inode: 9, Size: 13, State: record.StateClaimed,
		Target: record.TargetArchive, Owner: "gw1", Fence: "abc",
	}
	buf, err := rec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	key := record.FileKey(1, 9)
	if _, err := st.Create(context.Background(), key, buf); err != nil {
		t.Fatal(err)
	}
	tape := &memTape{}
	req := Request{
		FS: fs, Store: st, Key: key, Rec: rec,
		Mount: "/mnt", Endpoint: "root://eos:1094", Prefix: "/tape",
		UID: 4711, GID: 4711, ColdPool: "cold", HotPool: "hot",
		Client: tape, NodeID: "gw1",
	}
	if err := req.Do(context.Background()); err != nil {
		t.Fatal(err)
	}
	info, err := fs.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size != 0 || info.Uid != 4711 || info.Gid != 4711 || info.Mode.Perm() != 0 {
		t.Fatalf("sealed %+v", info)
	}
	if _, err := fs.Xattr(path, XattrArchive); err == nil {
		t.Fatal("archive request was not cleared")
	}
	if !OnTape(fs, path) {
		t.Fatal("state xattr")
	}
	if _, err := fs.XattrBytes(path, "system.posix_acl_access"); err == nil {
		t.Fatal("posix acl should be removed while archived")
	}
	uid, _ := fs.Xattr(path, XattrUID)
	mode, _ := fs.Xattr(path, XattrMode)
	if uid != "10" || mode != "640" {
		t.Fatalf("saved identity uid=%s mode=%s", uid, mode)
	}
	raw, _, err := st.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateArchived {
		t.Fatalf("state %s", got.State)
	}

	if err := fs.SetXattr(path, XattrRecall, "performance"); err != nil {
		t.Fatal(err)
	}
	rec = got
	rec.State = record.StateClaimed
	rec.Target = record.TargetRecall
	rec.RecallTo = "performance"
	rec.Owner = "gw1"
	rec.Fence = "def"
	buf, _ = rec.Marshal()
	if _, err := st.Put(context.Background(), key, buf); err != nil {
		t.Fatal(err)
	}
	req.Rec = rec
	if err := req.Do(context.Background()); err != nil {
		t.Fatal(err)
	}
	info, err = fs.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size != int64(len("payload-bytes")) || info.Uid != 10 || info.Gid != 20 || info.Mode.Perm() != 0o640 {
		t.Fatalf("restored %+v", info)
	}
	if fs.LayoutPool(path) != "hot" {
		t.Fatalf("pool %s", fs.LayoutPool(path))
	}
	acl, err := fs.XattrBytes(path, "system.posix_acl_access")
	if err != nil || string(acl) != "acl" {
		t.Fatalf("acl %q %v", acl, err)
	}
	if OnTape(fs, path) {
		t.Fatal("archive marker remains")
	}
	if _, err := fs.Xattr(path, XattrRecall); err == nil {
		t.Fatal("recall request was not cleared")
	}
	body := tape.files["root://eos:1094//tape/data/old.dat"]
	if string(body) != "payload-bytes" {
		t.Fatalf("tape copy %q", body)
	}
}
