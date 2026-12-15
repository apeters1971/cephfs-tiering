package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
	if len(run.argv) != 1 || run.argv[0][0] != "hpack" || !hasArg(run.argv[0], "--zip-prefix=root://eos:1094//tape/hpack/a/alice") || !hasArg(run.argv[0], "--volume-size=10G") {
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

func TestRemoteArchiveDirPassesRemote(t *testing.T) {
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
			ArchiveDir: "root://eos.example.org//eos/meta",
			ZipPrefix:  "s3://bulk-bucket/hpack", MinSize: 32,
		},
	}
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	run := &remoteHpack{body: []byte(`{"sizes":{"uncompressed_bytes":40,"compressed_bytes":10}}`)}
	ag.backupRun = run

	ag.backupPass(context.Background())
	if len(run.argv) != 1 {
		t.Fatalf("argv %v", run.argv)
	}
	argv := run.argv[0]
	if argv[2] != "root://eos.example.org//eos/meta/a/alice" || !hasArg(argv, "--remote") || !hasArg(argv, "--zip-prefix=s3://bulk-bucket/hpack/a/alice") {
		t.Fatalf("full argv %v", argv)
	}
	raw, _, err := st.Get(context.Background(), backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeBackup(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.BaseBytes != 40 || got.BaseCompressed != 10 {
		t.Fatalf("state %+v", got)
	}
}

func TestRunningBackupPublishesProgress(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	dir := t.TempDir()
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: dir, ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	kv := memstore.New()
	ag := New(cfg, kv, fs, nil, nil, nil)
	ag.backupTick = 15 * time.Millisecond
	release := make(chan struct{})
	run := &holdHpack{
		release: release, started: make(chan struct{}),
		line: "Squashfs: 12.5% 100/800 files",
	}
	ag.backupRun = run

	done := make(chan struct{})
	go func() {
		ag.backupPass(context.Background())
		close(done)
	}()
	select {
	case <-run.started:
	case <-time.After(2 * time.Second):
		t.Fatal("backup did not start")
	}
	deadline := time.Now().Add(2 * time.Second)
	var got backup.State
	for time.Now().Before(deadline) {
		raw, _, err := kv.Get(context.Background(), backup.Key("a/alice"))
		if err == nil {
			got, _ = decodeBackup(raw)
			if got.Progress == run.line && got.Started > 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got.Progress != run.line || got.Started == 0 {
		t.Fatalf("state %+v", got)
	}
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("backup did not finish")
	}
	raw, _, err := kv.Get(context.Background(), backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err = decodeBackup(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Progress != "" || got.Started != 0 || got.BusyUntil != 0 || !strings.HasPrefix(got.Base, "full-") {
		t.Fatalf("finished state %+v", got)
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
	fail := &tokenFailHpack{err: errors.New("hpack --authz=s3cret-backup-token: unsquashfs failed")}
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
		Base: "full-2000-01-01_00-00-00", BaseBytes: 100, BaseImage: 10000,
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

func TestFailedBackupDirectoryIsRemoved(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	archive := t.TempDir()
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Nanosecond),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: archive, ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	ag := New(cfg, memstore.New(), fs, nil, nil, nil)
	ag.backupRun = partialHpack{}
	ag.backupPass(context.Background())
	leftover, err := os.ReadDir(filepath.Join(archive, "a", "alice"))
	if err != nil {
		t.Fatal(err)
	}
	if len(leftover) != 0 {
		t.Fatalf("partial archive left behind: %v", leftover)
	}
}

func TestRestartRemovesAnInterruptedArchive(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	archive := t.TempDir()
	prefix := filepath.Join(archive, "a", "alice")
	for _, name := range []string{"full-2026-12-07_12-00-00", "full-2026-12-08_12-00-00"} {
		if err := os.MkdirAll(filepath.Join(prefix, name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(24 * time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: archive, ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	st := memstore.New()
	raw, err := encodeBackup(backup.State{
		Path: "/mnt/a/alice", Owner: "gw-2",
		Base: "full-2026-12-07_12-00-00", BaseBytes: 100,
		NextRun: time.Now().Add(time.Hour).UnixNano(),
	})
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
	if len(run.argv) != 0 {
		t.Fatalf("ran %v", run.argv)
	}
	if _, err := os.Stat(filepath.Join(prefix, "full-2026-12-08_12-00-00")); !os.IsNotExist(err) {
		t.Fatalf("interrupted archive still present: %v", err)
	}
	if _, err := os.Stat(filepath.Join(prefix, "full-2026-12-07_12-00-00")); err != nil {
		t.Fatal(err)
	}
}

func TestRemoteLeftoverIsRemovedOnBothPrefixes(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	log := filepath.Join(t.TempDir(), "ops")
	script := filepath.Join(t.TempDir(), "xrdfs")
	body := `#!/bin/sh
op=$2
path=$3
echo "$op $path" >> "` + log + `"
case "$op" in
ls)
  case "$path" in
  */a/alice)
    echo "$path/full-2026-12-07_12-00-00"
    echo "$path/full-2026-12-08_12-00-00"
    ;;
  */full-2026-12-08_12-00-00)
    echo "$path/archive.0.zip"
    ;;
  esac
  ;;
stat)
  case "$path" in
  *.zip) printf 'Size:   1048576\nFlags:  16 (IsReadable)\n' ;;
  *) printf 'Size:   4096\nFlags:  19 (IsDir|IsReadable)\n' ;;
  esac
  ;;
esac
exit 0
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(24 * time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: "root://eos.example.org//eos/meta",
			ZipPrefix:  "root://eos.example.org:1094//eos/tape/hpack",
		},
	}
	kv := memstore.New()
	raw, err := encodeBackup(backup.State{
		Path: "/mnt/a/alice", Base: "full-2026-12-07_12-00-00",
		NextRun: time.Now().Add(time.Hour).UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Create(context.Background(), backup.Key("a/alice"), raw); err != nil {
		t.Fatal(err)
	}
	ag := New(cfg, kv, fs, nil, nil, nil)
	ag.xrdfs.Bin = script
	ag.backupPass(context.Background())
	ops, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	text := string(ops)
	for _, path := range []string{
		"rm /eos/meta/a/alice/full-2026-12-08_12-00-00/archive.0.zip",
		"rmdir /eos/meta/a/alice/full-2026-12-08_12-00-00",
		"rm /eos/tape/hpack/a/alice/full-2026-12-08_12-00-00/archive.0.zip",
		"rmdir /eos/tape/hpack/a/alice/full-2026-12-08_12-00-00",
	} {
		if !strings.Contains(text, path) {
			t.Fatalf("missing %s in %s", path, text)
		}
	}
	if strings.Contains(text, "rm /eos/meta/a/alice/full-2026-12-07_12-00-00") || strings.Contains(text, "rmdir /eos/tape/hpack/a/alice/full-2026-12-07_12-00-00") {
		t.Fatal(text)
	}
}

func TestRemoteZipCountIsPublished(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	script := filepath.Join(t.TempDir(), "xrdfs")
	body := `#!/bin/sh
op=$2
path=$3
case "$op" in
ls)
  case "$path" in
  */a/alice) echo "$path/full-2026-12-11_15-00-00" ;;
  */full-2026-12-11_15-00-00)
    echo "$path/archive.0.zip"
    echo "$path/archive.1.zip"
    ;;
  esac
  ;;
stat) printf 'Size:   26843545600\nFlags:  16 (IsReadable)\n' ;;
esac
exit 0
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: "root://eos.example.org//eos/meta",
			ZipPrefix:  "root://eos.example.org//eos/tape/hpack",
		},
	}
	kv := memstore.New()
	ag := New(cfg, kv, fs, nil, nil, nil)
	ag.xrdfs.Bin = script
	ag.zipEvery = 15 * time.Millisecond
	release := make(chan struct{})
	run := &holdHpack{release: release, started: make(chan struct{})}
	ag.backupRun = run
	done := make(chan struct{})
	go func() {
		ag.backupPass(context.Background())
		close(done)
	}()
	select {
	case <-run.started:
	case <-time.After(2 * time.Second):
		t.Fatal("backup did not start")
	}
	deadline := time.Now().Add(2 * time.Second)
	var got backup.State
	for time.Now().Before(deadline) {
		raw, _, err := kv.Get(context.Background(), backup.Key("a/alice"))
		if err == nil {
			got, _ = decodeBackup(raw)
			if got.Progress == "2 ZIP files · 50 GiB" {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	<-done
	if got.Progress != "2 ZIP files · 50 GiB" {
		t.Fatalf("progress %q", got.Progress)
	}
}

func TestBusyTreeKeepsItsArchive(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	archive := t.TempDir()
	prefix := filepath.Join(archive, "a", "alice")
	partial := filepath.Join(prefix, "full-2026-12-08_12-00-00")
	if err := os.MkdirAll(partial, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(time.Nanosecond),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: archive, ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	st := memstore.New()
	raw, err := encodeBackup(backup.State{
		Path: "/mnt/a/alice", Owner: "gw-1",
		BusyUntil: time.Now().Add(time.Minute).UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(context.Background(), backup.Key("a/alice"), raw); err != nil {
		t.Fatal(err)
	}
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.backupRun = failHpack{}
	ag.backupPass(context.Background())
	if _, err := os.Stat(partial); err != nil {
		t.Fatal(err)
	}
}

func TestIdleTreeRecordsTheCephSizeAndCompressedBytes(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	if err := fs.SetXattr("/mnt/a/alice", "ceph.dir.rbytes", "3500"); err != nil {
		t.Fatal(err)
	}
	archive := t.TempDir()
	base := "full-2026-12-07_12-00-00"
	dir := filepath.Join(archive, "a", "alice", base)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"sizes":{"uncompressed_bytes":3500,"compressed_bytes":1000}}`)
	if err := os.WriteFile(filepath.Join(dir, "archive.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(24 * time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: archive, ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	st := memstore.New()
	raw, err := encodeBackup(backup.State{
		Path: "/mnt/a/alice", Owner: "gw-2", Base: base, BaseBytes: 3500,
		NextRun: time.Now().Add(time.Hour).UnixNano(),
	})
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
	if len(run.argv) != 0 {
		t.Fatalf("ran %v", run.argv)
	}
	gotRaw, _, err := st.Get(context.Background(), backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeBackup(gotRaw)
	if err != nil {
		t.Fatal(err)
	}
	if got.TreeBytes != 3500 || got.BaseCompressed != 1000 || got.BaseBytes != 3500 {
		t.Fatalf("state %+v", got)
	}
}

func TestIdleIncrementalRecordsTheSquashfsImage(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{"/mnt", "/mnt/a", "/mnt/a/alice"} {
		fs.Mkdir(dir)
	}
	archive := t.TempDir()
	incr := "incr-2026-12-15_12-00-00"
	dir := filepath.Join(archive, "a", "alice", incr)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"sizes":{"uncompressed_bytes":0,"compressed_bytes":0},"files":{"inlined":12}}`)
	if err := os.WriteFile(filepath.Join(dir, "archive.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "archive.sqsh"), bytes.Repeat([]byte("x"), 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{
			Enabled: true, Level: 2, Interval: config.Duration(24 * time.Hour),
			FullRatio: 0.5, MaxTasks: 1, Bin: "hpack", MergeBin: "hmerge",
			ArchiveDir: archive, ZipPrefix: "root://eos:1094//tape/hpack",
		},
	}
	st := memstore.New()
	raw, err := encodeBackup(backup.State{
		Path: "/mnt/a/alice", Base: "full-2026-12-11_14-32-44",
		Incr: incr, IncrBytes: 0,
		NextRun: time.Now().Add(time.Hour).UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(context.Background(), backup.Key("a/alice"), raw); err != nil {
		t.Fatal(err)
	}
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.backupRun = &fakeHpack{}
	ag.backupPass(context.Background())
	gotRaw, _, err := st.Get(context.Background(), backup.Key("a/alice"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeBackup(gotRaw)
	if err != nil {
		t.Fatal(err)
	}
	if got.IncrBytes != 0 || got.IncrImage != 4096 || backup.IncrementalSize(got) != 4096 {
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

type tokenFailHpack struct {
	calls int
	err   error
}

func (f *tokenFailHpack) Run(context.Context, []string) ([]byte, error) {
	f.calls++
	return nil, f.err
}

type failHpack struct{}

func (failHpack) Run(context.Context, []string) ([]byte, error) {
	return nil, errors.New("Failed to open ZIP volume for writing")
}

type partialHpack struct{}

func (partialHpack) Run(_ context.Context, argv []string) ([]byte, error) {
	if len(argv) < 4 {
		return nil, errors.New("argv")
	}
	if err := os.MkdirAll(filepath.Join(argv[2], argv[3]), 0o755); err != nil {
		return nil, err
	}
	return nil, errors.New("Failed to open ZIP volume for writing")
}

type holdHpack struct {
	release chan struct{}
	started chan struct{}
	line    string
	once    sync.Once
}

func (h *holdHpack) Run(ctx context.Context, argv []string) ([]byte, error) {
	return h.RunWatch(ctx, argv, nil)
}

func (h *holdHpack) RunWatch(ctx context.Context, argv []string, report func(string)) ([]byte, error) {
	if report != nil {
		report(h.line)
	}
	h.once.Do(func() {
		if h.started != nil {
			close(h.started)
		}
	})
	select {
	case <-h.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if len(argv) < 4 {
		return nil, errors.New("argv")
	}
	name, dir := argv[3], argv[2]
	body := []byte(`{"sizes":{"uncompressed_bytes":40,"compressed_bytes":10}}`)
	if strings.Contains(dir, "://") {
		return body, nil
	}
	if err := os.MkdirAll(filepath.Join(dir, name), 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, name, "archive.json"), body, 0o644); err != nil {
		return nil, err
	}
	return body, nil
}

type remoteHpack struct {
	argv [][]string
	body []byte
}

func (f *remoteHpack) Run(_ context.Context, argv []string) ([]byte, error) {
	f.argv = append(f.argv, append([]string(nil), argv...))
	return f.body, nil
}

type fakeHpack struct {
	argv [][]string
}

func (f *fakeHpack) Run(_ context.Context, argv []string) ([]byte, error) {
	f.argv = append(f.argv, append([]string(nil), argv...))
	name, dir := argv[3], argv[2]
	if argv[0] == "hmerge" {
		name, dir = argv[6], argv[5]
	}
	if err := os.MkdirAll(filepath.Join(dir, name), 0o755); err != nil {
		return nil, err
	}
	n := int64(100)
	if strings.HasPrefix(name, "incr") {
		n = 80
	}
	body := []byte(`{"sizes":{"uncompressed_bytes":` + strconv.FormatInt(n, 10) + `}}`)
	if err := os.WriteFile(filepath.Join(dir, name, "archive.json"), body, 0o644); err != nil {
		return nil, err
	}
	return body, os.WriteFile(filepath.Join(dir, name, "archive.sqsh"), bytes.Repeat([]byte("x"), int(n)), 0o644)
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
