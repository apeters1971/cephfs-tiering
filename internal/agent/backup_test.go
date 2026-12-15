package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/membership"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store/memstore"
)

func TestBackupFullThenMergeWhenTheIncrementalIsLarge(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	dir := t.TempDir()
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Nanosecond),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: dir, ZipPrefix: "root://eos:1094//tape/hpack", MinSize: 32,
		},
	}
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	run := &fakeHpack{}
	ag.backupRun = run

	ag.backupPass(context.Background())
	if len(run.argv) != 1 || run.argv[0][0] != "hpack" || !hasArg(run.argv[0], "--zip-prefix=root://eos:1094//tape/hpack/a/alice") {
		t.Fatalf("full argv %v", run.argv)
	}

	ag.backupPass(context.Background())
	var sawRef, sawMerge bool
	for _, argv := range run.argv {
		if argv[0] == "hpack" && hasArg(argv, "--ref") {
			sawRef = true
		}
		if argv[0] == "hmerge" {
			sawMerge = true
		}
	}
	if !sawRef || !sawMerge {
		t.Fatalf("incremental over half the full should merge, argv %v", run.argv)
	}
	raw, _, err := st.Get(context.Background(), backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeBackup(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Owner != "gw-1" || !strings.HasPrefix(got.Base, "merge-") || got.PendingMerge {
		t.Fatalf("state %+v", got)
	}
}

func TestBackupKeepsTheErrorUntilTheNextSuccess(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: t.TempDir(), ZipPrefix: "root://eos:1094//tape/hpack",
			Token: "s3cret-backup-token",
		},
	}
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	fail := &failHpack{err: errors.New("hpack --authz=s3cret-backup-token: unsquashfs failed")}
	ag.backupRun = fail
	ctx := context.Background()
	ag.backupPass(ctx)
	ag.backupPass(ctx)
	if fail.calls != 1 {
		t.Fatalf("retried while waiting, calls %d", fail.calls)
	}
	raw, rev, err := st.Get(ctx, backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeBackup(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Base != "" || got.BusyUntil != 0 || got.NextRun <= time.Now().UnixNano() {
		t.Fatalf("state %+v", got)
	}
	if strings.Contains(got.LastError, "s3cret-backup-token") || !strings.Contains(got.LastError, "[redacted]") || !strings.Contains(got.LastError, "unsquashfs failed") {
		t.Fatalf("error %q", got.LastError)
	}
	got.NextRun = 0
	buf, err := encodeBackup(got)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CAS(ctx, backup.Key("a/alice"), buf, rev); err != nil {
		t.Fatal(err)
	}
	ag.backupRun = &fakeHpack{}
	ag.backupPass(ctx)
	raw, _, err = st.Get(ctx, backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err = decodeBackup(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastError != "" || !strings.HasPrefix(got.Base, "full-") {
		t.Fatalf("state %+v", got)
	}
}

func TestBackupLeavesALiveOwnersTreeAlone(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: t.TempDir(), ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	st := memstore.New()
	owned := backup.State{Path: "/mnt/a/alice", Owner: "gw-2", Base: "full-kept", BaseBytes: 10}
	buf, err := encodeBackup(owned)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(context.Background(), backup.Key("a/alice"), buf); err != nil {
		t.Fatal(err)
	}
	peer, err := json.Marshal(membership.Beat{ID: "gw-2", At: time.Now().UnixNano()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Put(context.Background(), record.GatewayKey("gw-2"), peer); err != nil {
		t.Fatal(err)
	}
	ag := New(cfg, st, fs, nil, nil, nil)
	run := &fakeHpack{}
	ag.backupRun = run
	ag.backupPass(context.Background())
	if len(run.argv) != 0 {
		t.Fatalf("ran %v", run.argv)
	}
}

type failHpack struct {
	calls int
	err   error
}

func (f *failHpack) Run(context.Context, []string) error {
	f.calls++
	return f.err
}

type fakeHpack struct {
	argv [][]string
}

func (f *fakeHpack) Run(_ context.Context, argv []string) error {
	f.argv = append(f.argv, append([]string(nil), argv...))
	name, dir := argv[3], argv[2]
	if argv[0] == "hmerge" {
		name, dir = argv[6], argv[5]
	}
	if err := os.MkdirAll(filepath.Join(dir, name), 0o755); err != nil {
		return err
	}
	n := int64(100)
	if strings.HasPrefix(name, "incr") {
		n = 80
	}
	body := []byte(`{"sizes":{"uncompressed_bytes":` + strconv.FormatInt(n, 10) + `}}`)
	return os.WriteFile(filepath.Join(dir, name, "archive.json"), body, 0o644)
}

func hasArg(argv []string, want string) bool {
	for _, a := range argv {
		if a == want {
			return true
		}
	}
	return false
}

func encodeBackup(st backup.State) ([]byte, error) {
	return json.Marshal(st)
}

func decodeBackup(raw []byte) (backup.State, error) {
	var st backup.State
	err := json.Unmarshal(raw, &st)
	return st, err
}
