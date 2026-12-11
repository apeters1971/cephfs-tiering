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
	"cephfs-tiering/internal/control"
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

func TestBackupPauseDoesNotStartATree(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Nanosecond),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: t.TempDir(), ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	st := memstore.New()
	ctx := context.Background()
	on := true
	if _, err := control.Apply(ctx, st, "gw-1", time.Now(), control.Patch{BackupPaused: &on}); err != nil {
		t.Fatal(err)
	}
	ag := New(cfg, st, fs, nil, nil, nil)
	run := &fakeHpack{}
	ag.backupRun = run
	ag.backupPass(ctx)
	if len(run.argv) != 0 {
		t.Fatalf("ran %v", run.argv)
	}
	if _, _, err := st.Get(ctx, backup.Key("a/alice")); err == nil {
		t.Fatal("claimed a tree while backups are paused")
	}
}

func TestBackupContinuesAnImageWrittenByAnotherGateway(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Nanosecond),
			FullRatio: 1, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: t.TempDir(), ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	st := memstore.New()
	prev := backup.State{
		Path: "/mnt/a/alice", Owner: "gw-2",
		Base: "full-2000-01-01_00-00-00", BaseBytes: 100,
	}
	raw, err := encodeBackup(prev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(context.Background(), backup.Key("a/alice"), raw); err != nil {
		t.Fatal(err)
	}
	ag := New(cfg, st, fs, nil, nil, nil)
	run := &fakeHpack{}
	ag.backupRun = run
	ag.backupPass(context.Background())
	if len(run.argv) != 1 || !hasArg(run.argv[0], "--ref") || !hasArg(run.argv[0], prev.Base) {
		t.Fatalf("incremental argv %v", run.argv)
	}
	gotRaw, _, err := st.Get(context.Background(), backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeBackup(gotRaw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Base != prev.Base || !strings.HasPrefix(got.Incr, "incr-") || got.Owner != "gw-1" {
		t.Fatalf("state %+v", got)
	}
}

func TestBackupFailureIsCounted(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Nanosecond),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: t.TempDir(), ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	ag := New(cfg, memstore.New(), fs, nil, nil, nil)
	sink := &noteSink{}
	ag.SetActivity(sink)
	ag.backupRun = failHpack{}
	ag.backupPass(context.Background())
	if len(sink.kinds) != 1 || sink.kinds[0] != "failed" {
		t.Fatalf("notes %v", sink.kinds)
	}
}

type noteSink struct {
	kinds []string
}

func (n *noteSink) NoteTier(bool, int64, bool) {}

func (n *noteSink) NoteBackup(kind string, _ int64) {
	n.kinds = append(n.kinds, kind)
}

type failHpack struct{}

func (failHpack) Run(context.Context, []string) error {
	return errors.New("Failed to open ZIP volume for writing")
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
