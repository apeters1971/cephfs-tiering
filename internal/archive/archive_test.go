package archive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/migrate"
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

func TestWithAuthzAppendsTheToken(t *testing.T) {
	plain := "root://eos:1094//tape/a"
	if got := WithAuthz(plain, ""); got != plain {
		t.Fatalf("empty token changed the URL to %s", got)
	}
	if got := WithAuthz(plain, "sekret"); got != plain+"?authz=sekret" {
		t.Fatalf("url %s", got)
	}
	if got := WithAuthz(plain+"?authz=old", "new"); got != plain+"?authz=new" {
		t.Fatalf("replacement %s", got)
	}
	if redactAuthz("xrdcp "+plain+"?authz=sekret failed") != "xrdcp "+plain+"?authz=REDACTED failed" {
		t.Fatal("token leaked into the error")
	}
}

func TestTokenIsSentButNotStored(t *testing.T) {
	fs, tape, req := sealSetup(t)
	req.Token = "sekret"
	if err := req.Do(context.Background()); err != nil {
		t.Fatal(err)
	}
	stored, err := fs.Xattr(req.Rec.Path, XattrRemote)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stored, "authz") || strings.Contains(stored, "sekret") {
		t.Fatalf("token was stored in %s", stored)
	}
	want := stored + "?authz=sekret"
	if _, ok := tape.files[want]; !ok {
		t.Fatalf("upload URL keys %v", keysOf(tape))
	}
	req.Rec.Target = record.TargetRecall
	req.Rec.RecallTo = "capacity"
	if err := req.restore(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func keysOf(tape *memTape) []string {
	var keys []string
	for k := range tape.files {
		keys = append(keys, k)
	}
	return keys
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
	mtime := time.Unix(3_000, 0)
	fs.SetTimes(path, time.Unix(4_000, 0), mtime)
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
	if got.State != record.StateArchived || got.Size != 13 {
		t.Fatalf("state %s size %d", got.State, got.Size)
	}

	if err := fs.SetXattr(path, XattrRecall, "performance"); err != nil {
		t.Fatal(err)
	}
	if remote, _ := fs.Xattr(path, XattrRemote); remote != "root://eos:1094//tape/data/old.dat" {
		t.Fatalf("saved remote %q", remote)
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
	// A changed prefix must not lose the file: recall reads the saved URL.
	req.Prefix = "/elsewhere"
	if err := req.Do(context.Background()); err != nil {
		t.Fatal(err)
	}
	info, err = fs.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size != int64(len("payload-bytes")) || info.Uid != 10 || info.Gid != 20 || info.Mode.Perm() != 0o640 || info.Inode == 9 {
		t.Fatalf("restored %+v", info)
	}
	if !info.ModTime.Equal(mtime) {
		t.Fatalf("mtime %v", info.ModTime)
	}
	for _, name := range sealXattrs {
		if _, err := fs.Xattr(path, name); err == nil {
			t.Fatalf("%s remains after recall", name)
		}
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

func sealSetup(t *testing.T) (*fsys.Mem, *memTape, Request) {
	t.Helper()
	fs := fsys.NewMem()
	const path = "/mnt/data/old.dat"
	fs.Seed(path, 1, 9, []byte("payload-bytes"))
	if err := fs.Chown(path, 10, 20); err != nil {
		t.Fatal(err)
	}
	if err := fs.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	st := memstore.New()
	rec := record.File{
		Path: path, Inode: 9, Size: 13, State: record.StateClaimed,
		Target: record.TargetArchive, Owner: "gw1", Fence: "abc",
	}
	buf, err := rec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	key := record.FileKey(0, 9)
	if _, err := st.Create(context.Background(), key, buf); err != nil {
		t.Fatal(err)
	}
	tape := &memTape{}
	return fs, tape, Request{
		FS: fs, Store: st, Key: key, Rec: rec,
		Mount: "/mnt", Endpoint: "root://eos:1094", Prefix: "/tape",
		UID: 4711, GID: 4711, ColdPool: "cold", HotPool: "hot",
		Client: tape, NodeID: "gw1",
	}
}

func assertUntouched(t *testing.T, fs *fsys.Mem, path string) {
	t.Helper()
	info, err := fs.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size != 13 || info.Uid != 10 || info.Gid != 20 || info.Mode.Perm() != 0o640 {
		t.Fatalf("file changed: %+v", info)
	}
	if OnTape(fs, path) {
		t.Fatal("file is marked archived")
	}
	for _, name := range sealXattrs {
		if _, err := fs.Xattr(path, name); err == nil {
			t.Fatalf("%s left behind", name)
		}
	}
}

func TestSealRefusesAnOpenFile(t *testing.T) {
	fs, tape, req := sealSetup(t)
	req.Busy = func(context.Context, uint64, uint64) bool { return true }
	if err := req.Do(context.Background()); !errors.Is(err, migrate.ErrOpen) {
		t.Fatalf("err %v", err)
	}
	if len(tape.files) != 0 {
		t.Fatal("an open file was uploaded")
	}
	assertUntouched(t, fs, req.Rec.Path)
}

func TestSealRollsBackWhenOpenedDuringLockDown(t *testing.T) {
	fs, _, req := sealSetup(t)
	calls := 0
	req.Busy = func(context.Context, uint64, uint64) bool {
		calls++
		return calls == 2
	}
	if err := req.Do(context.Background()); !errors.Is(err, migrate.ErrOpen) {
		t.Fatalf("err %v", err)
	}
	assertUntouched(t, fs, req.Rec.Path)
}

func TestSealIgnoresForgedIdentity(t *testing.T) {
	fs, _, req := sealSetup(t)
	path := req.Rec.Path
	for name, v := range map[string]string{XattrCopied: "1", XattrUID: "0", XattrMode: "4755", XattrState: stateOn} {
		if err := fs.SetXattr(path, name, v); err != nil {
			t.Fatal(err)
		}
	}
	recall := req
	recall.Rec.Target = record.TargetRecall
	recall.Rec.RecallTo = "capacity"
	if err := recall.restore(context.Background()); !errors.Is(err, migrate.ErrSkip) {
		t.Fatalf("recall of a file not sealed here: %v", err)
	}
	if err := req.Do(context.Background()); err != nil {
		t.Fatal(err)
	}
	if uid, _ := fs.Xattr(path, XattrUID); uid != "10" {
		t.Fatalf("saved uid %q", uid)
	}
	if mode, _ := fs.Xattr(path, XattrMode); mode != "640" {
		t.Fatalf("saved mode %q", mode)
	}
}

func TestRecallAlreadyOnPoolDoesNotDownload(t *testing.T) {
	fs := fsys.NewMem()
	const path = "/mnt/data/back.dat"
	fs.Seed(path, 1, 9, []byte("payload-bytes"))
	if err := fs.SetXattr(path, fsys.LayoutPoolXattr, "hot"); err != nil {
		t.Fatal(err)
	}
	st := memstore.New()
	rec := record.File{
		Path: path, Dev: 1, Inode: 9, Size: int64(len("payload-bytes")),
		State: record.StateClaimed, Target: record.TargetRecall, RecallTo: "performance",
		Owner: "gw", Fence: "abc", LeaseUntil: time.Now().Add(time.Minute).UnixNano(),
	}
	buf, err := rec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	key := record.FileKey(0, 9)
	if _, err := st.Create(context.Background(), key, buf); err != nil {
		t.Fatal(err)
	}
	tape := &memTape{}
	err = Request{
		FS: fs, Store: st, Key: key, Rec: rec,
		HotPool: "hot", ColdPool: "cold", Client: tape, NodeID: "gw",
	}.Do(context.Background())
	if !errors.Is(err, migrate.ErrInPlace) {
		t.Fatalf("err %v", err)
	}
	if len(tape.files) != 0 {
		t.Fatal("downloaded a file that is already on the pool")
	}
	info, err := fs.Stat(path)
	if err != nil || info.Inode != 9 {
		t.Fatalf("inode %v %v", info.Inode, err)
	}
	raw, _, err := st.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StatePromoted || !got.Recalled || got.Fence != "" || got.Tier != "hot" {
		t.Fatalf("stored %+v", got)
	}
}

func TestStoredTapeURLMustStayOnTheEndpoint(t *testing.T) {
	if !underEndpoint("root://eos:1094", "root://eos:1094//tape/a") {
		t.Fatal("path below the endpoint")
	}
	if underEndpoint("root://eos:1094", "root://evil//tape/a") {
		t.Fatal("a different host was accepted")
	}
	if underEndpoint("root://eos:1094", "root://eos:1094.evil//tape/a") {
		t.Fatal("a host prefix was accepted")
	}
}

func TestXrdcpComparesChecksums(t *testing.T) {
	got := strings.Join(Xrdcp{Checksum: "adler32"}.args("a", "b"), " ")
	if got != "-f --cksum adler32:source a b" {
		t.Fatalf("args %q", got)
	}
	if got := strings.Join(Xrdcp{Checksum: "none"}.args("a", "b"), " "); got != "-f a b" {
		t.Fatalf("args %q", got)
	}
}

func TestXrdEnvKeepsSSSWhenTheServiceHasNoHome(t *testing.T) {
	got := xrdEnv([]string{"PATH=/usr/bin", "HOME=", "XrdSecSSSKT="})
	if envValue(got, "HOME") != "/root" || envValue(got, "XrdSecSSSKT") != "/root/.xrd/sss.keytab" || envValue(got, "XrdSecPROTOCOL") != "" {
		t.Fatalf("env %v", got)
	}
	kept := xrdEnv([]string{"HOME=/root", "XrdSecSSSKT=/etc/xrootd/sss.keytab", "XrdSecPROTOCOL=sss,unix"})
	if envValue(kept, "XrdSecSSSKT") != "/etc/xrootd/sss.keytab" || envValue(kept, "XrdSecPROTOCOL") != "sss,unix" {
		t.Fatalf("override lost: %v", kept)
	}
}
