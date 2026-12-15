package agent

import (
	"context"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"cephfs-tiering/internal/archive"
	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/control"
	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/probe"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store/memstore"
)

func TestPreferredSpreadsAndOrphans(t *testing.T) {
	live := []string{"b", "a"}
	now := time.Now()
	if !preferred("a", live, 0, now, now, time.Minute) {
		t.Fatal("inode 0 belongs to a")
	}
	if preferred("b", live, 0, now, now, time.Hour) {
		t.Fatal("fresh inode 0 is not b's")
	}
	if !preferred("b", live, 0, now.Add(-time.Hour), now, time.Minute) {
		t.Fatal("orphan should be claimable by anyone")
	}
}

func TestTapeNameSeparatesMounts(t *testing.T) {
	one := &Agent{cfg: config.Config{Mount: "/mnt"}}
	if got := one.tapeName("/mnt", "/mnt/a/b"); got != "a/b" {
		t.Fatalf("single mount %q", got)
	}
	many := &Agent{cfg: config.Config{Mount: "/cern/home", Mounts: []config.Mount{{Path: "/dhome00"}, {Path: "/dhome01"}}}}
	if got := many.tapeName("/dhome01", "/dhome01/a/b"); got != "dhome01/a/b" {
		t.Fatalf("several mounts %q", got)
	}
}

func TestHoldLeaseExtendsTheClaim(t *testing.T) {
	st := memstore.New()
	ag := &Agent{id: "gw1", store: st, cfg: config.Config{LockTTL: config.Duration(3 * time.Second)}}
	rec := record.File{Path: "/mnt/a", Owner: "gw1", Fence: "f", State: record.StateClaimed, LeaseUntil: 1}
	buf, err := rec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	key := record.FileKey(0, 1)
	if _, err := st.Create(context.Background(), key, buf); err != nil {
		t.Fatal(err)
	}
	stop := ag.holdLease(context.Background(), key, rec)
	time.Sleep(1200 * time.Millisecond)
	stop()
	raw, _, err := st.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.LeaseUntil <= time.Now().UnixNano() {
		t.Fatal("lease was not extended while waiting")
	}
}

func TestAgentMigratesQueuedFile(t *testing.T) {
	fs := fsys.NewMem()
	cfg := config.Config{
		NodeID: "gw1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		MinIdle: config.Duration(0), StableWindow: config.Duration(0),
		LockTTL: config.Duration(time.Minute), OrphanAfter: config.Duration(time.Second),
		MaxAttempts: 4,
		Gateway:     config.GatewayConfig{MaxTasks: 2},
		Global:      config.GlobalConfig{MaxBytesPerSec: 1 << 20, MaxFilesPerSec: 10},
	}
	if err := fs.EnsureCold(cfg.TempDir, cfg.HoldDir, cfg.ColdPool); err != nil {
		t.Fatal(err)
	}
	const path = "/mnt/data/a"
	fs.Seed(path, 1, 9, []byte("payload-bytes"))
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.observe(context.Background(), probe.Candidate{Path: path, Dev: 1, Inode: 9, Size: int64(len("payload-bytes"))})
	keys := ag.takePending(1)
	if len(keys) != 1 {
		t.Fatal(keys)
	}
	rec, rev, ok := ag.claim(context.Background(), keys[0])
	if !ok {
		t.Fatal("claim")
	}
	ag.runClaimed(context.Background(), keys[0], rec, rev)
	raw, _, err := st.Get(context.Background(), record.FileKey(0, 9))
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateCold {
		t.Fatalf("state %s err %s", got.State, got.LastError)
	}
}

func TestScanReconcilePromotesColdFile(t *testing.T) {
	fs := fsys.NewMem()
	fs.Mkdir("/mnt")
	fs.Seed("/mnt/fresh.dat", 1, 4, []byte("0123456789"))
	fs.SetTimes("/mnt/fresh.dat", time.Now(), time.Now())
	fs.SetXattr("/mnt", "ceph.dir.rctime", "1.0")
	fs.SetXattr("/mnt/fresh.dat", fsys.LayoutPoolXattr, "cold")
	old := time.Now().Add(-48 * time.Hour)
	fs.Seed("/mnt/stale.dat", 1, 5, []byte("0123456789"))
	fs.SetTimes("/mnt/stale.dat", old, old)
	fs.SetXattr("/mnt/stale.dat", fsys.LayoutPoolXattr, "hot")
	fs.Seed("/mnt/other.dat", 1, 6, []byte("0123456789"))
	fs.SetTimes("/mnt/other.dat", old, old)
	fs.SetXattr("/mnt/other.dat", fsys.LayoutPoolXattr, "archive")
	cfg := config.Config{
		NodeID: "gw1", Mount: "/mnt", HotPool: "hot", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Policy: config.PolicyConfig{Offline: config.OfflinePolicy{
			Reconcile: true,
			MinBytes:  1,
			AccessAge: config.Duration(24 * time.Hour),
			ModifyAge: config.Duration(24 * time.Hour),
		}},
	}
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.runScan(context.Background())

	raw, _, err := st.Get(context.Background(), record.FileKey(0, 4))
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StatePromote || got.Target != record.TargetHot || !got.Force {
		t.Fatalf("fresh file on cold pool: %+v", got)
	}
	raw, _, err = st.Get(context.Background(), record.FileKey(0, 5))
	if err != nil {
		t.Fatal(err)
	}
	got, err = record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateHot || got.Target == record.TargetHot {
		t.Fatalf("stale file on hot pool: %+v", got)
	}
	if _, _, err := st.Get(context.Background(), record.FileKey(0, 6)); err == nil {
		t.Fatal("a pool that is neither hot nor cold must be left alone")
	}
}

func TestObserveAppliesRealtimePolicy(t *testing.T) {
	fs := fsys.NewMem()
	cfg := config.Config{
		NodeID: "gw1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Policy: config.PolicyConfig{
			HotExtensions: []string{".tmp"},
			Realtime:      config.RealtimePolicy{MinBytes: 100},
			Fullness:      config.FullnessPolicy{Percent: 90, MinBytes: 10},
		},
	}
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.observe(context.Background(), probe.Candidate{Path: "/mnt/small.dat", Dev: 1, Inode: 1, Size: 50})
	ag.observe(context.Background(), probe.Candidate{Path: "/mnt/big.tmp", Dev: 1, Inode: 2, Size: 500})
	if n := len(ag.takePending(10)); n != 0 {
		t.Fatalf("queued %d files before the cutoff", n)
	}
	ag.observe(context.Background(), probe.Candidate{Path: "/mnt/big.dat", Dev: 1, Inode: 3, Size: 100})
	if keys := ag.takePending(10); len(keys) != 1 || keys[0] != record.FileKey(0, 3) {
		t.Fatalf("realtime keys %#v", keys)
	}
	fs.SetUsage(1000, 50)
	full := New(cfg, memstore.New(), fs, nil, nil, nil)
	full.observe(context.Background(), probe.Candidate{Path: "/mnt/tight.dat", Dev: 1, Inode: 4, Size: 10})
	if keys := full.takePending(10); len(keys) != 1 || keys[0] != record.FileKey(0, 4) {
		t.Fatalf("fullness keys %#v", keys)
	}
}

func TestScanQueuesTapeAndRecall(t *testing.T) {
	fs := fsys.NewMem()
	fs.Mkdir("/mnt")
	fs.Mkdir("/mnt/data")
	old := time.Now().Add(-48 * time.Hour)
	fs.Seed("/mnt/data/log-old.dat", 1, 4, []byte("0123456789"))
	fs.SetTimes("/mnt/data/log-old.dat", old, old)
	fs.Seed("/mnt/data/log-new.dat", 1, 5, []byte("0123456789"))
	fs.SetTimes("/mnt/data/log-new.dat", time.Now(), time.Now())
	fs.Seed("/mnt/data/keep.dat", 1, 6, []byte("0123456789"))
	fs.SetTimes("/mnt/data/keep.dat", time.Now(), time.Now())
	if err := fs.SetXattr("/mnt/data/keep.dat", archive.XattrArchive, "1"); err != nil {
		t.Fatal(err)
	}
	fs.Seed("/mnt/data/back.dat", 1, 7, []byte("x"))
	if err := fs.SetXattr("/mnt/data/back.dat", archive.XattrState, "archive"); err != nil {
		t.Fatal(err)
	}
	if err := fs.SetXattr("/mnt/data/back.dat", archive.XattrRecall, "capacity"); err != nil {
		t.Fatal(err)
	}
	fs.SetXattr("/mnt", "ceph.dir.rctime", "1.0")
	cfg := config.Config{
		NodeID: "gw1", Mount: "/mnt", HotPool: "hot", ColdPool: "cold",
		MinSize: 1 << 40,
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Archive: config.ArchiveConfig{Endpoint: "root://eos:1094", Prefix: "/tape", UID: 9, GID: 9},
		Policy: config.PolicyConfig{Archive: config.ArchivePolicy{
			Enabled: true, MinBytes: 1, AccessAge: config.Duration(24 * time.Hour),
			ModifyAge: config.Duration(24 * time.Hour), Prefixes: []string{"data"}, Names: []string{"log-"},
		}},
	}
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.runScan(context.Background())

	assertState := func(ino uint64, state record.State, target, recall string) {
		t.Helper()
		raw, _, err := st.Get(context.Background(), record.FileKey(0, ino))
		if err != nil {
			t.Fatal(err)
		}
		got, err := record.Unmarshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != state || got.Target != target || got.RecallTo != recall {
			t.Fatalf("inode %d: %+v", ino, got)
		}
	}
	assertState(4, record.StateArchive, record.TargetArchive, "")
	assertState(6, record.StateArchive, record.TargetArchive, "")
	assertState(7, record.StateRecall, record.TargetRecall, "capacity")
	if _, _, err := st.Get(context.Background(), record.FileKey(0, 5)); err == nil {
		t.Fatal("a young file must not be archived by the policy")
	}
}

func TestObserveSkipsTheBackupDirectory(t *testing.T) {
	fs := fsys.NewMem()
	cfg := config.Config{
		NodeID: "gw1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Backup: config.BackupConfig{ArchiveDir: "/mnt/images"},
		Policy: config.PolicyConfig{Realtime: config.RealtimePolicy{MinBytes: 1}},
	}
	ag := New(cfg, memstore.New(), fs, nil, nil, nil)
	ag.observe(context.Background(), probe.Candidate{Path: "/mnt/images/full.img", Dev: 1, Inode: 1, Size: 100})
	ag.observe(context.Background(), probe.Candidate{Path: "/mnt/ok.dat", Dev: 1, Inode: 2, Size: 100})
	keys := ag.takePending(10)
	if len(keys) != 1 || keys[0] != record.FileKey(0, 2) {
		t.Fatalf("keys %#v", keys)
	}
}

func TestObserveHonorsSubtree(t *testing.T) {
	fs := fsys.NewMem()
	cfg := config.Config{
		NodeID: "gw1", Mount: "/mnt", ColdPool: "cold",
		TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		Policy: config.PolicyConfig{
			Prefixes: []string{"data/alice"},
			Realtime: config.RealtimePolicy{MinBytes: 1},
		},
	}
	ag := New(cfg, memstore.New(), fs, nil, nil, nil)
	ag.observe(context.Background(), probe.Candidate{Path: "/mnt/data/alice/big.dat", Dev: 1, Inode: 3, Size: 100})
	ag.observe(context.Background(), probe.Candidate{Path: "/mnt/data/bob/big.dat", Dev: 1, Inode: 4, Size: 100})
	keys := ag.takePending(10)
	if len(keys) != 1 || keys[0] != record.FileKey(0, 3) {
		t.Fatalf("subtree keys %#v", keys)
	}
}

func TestPolicySkipsADisabledWarmPool(t *testing.T) {
	fs := fsys.NewMem()
	cfg := config.Config{
		NodeID: "gw1", Mount: "/cern/home", ColdPool: "none",
		Mounts: []config.Mount{{Path: "/dhome00"}, {Path: "/dhome01"}},
		Policy: config.PolicyConfig{Realtime: config.RealtimePolicy{MinBytes: 1}},
	}
	ag := New(cfg, memstore.New(), fs, nil, nil, nil)
	ag.observe(context.Background(), probe.Candidate{Path: "/dhome00/a.dat", Dev: 1, Inode: 3, Size: 100})
	ag.observe(context.Background(), probe.Candidate{Path: "/dhome01/b.dat", Dev: 1, Inode: 4, Size: 100})
	if n := len(ag.takePending(10)); n != 0 {
		t.Fatalf("queued %d files onto a disabled warm pool", n)
	}
}

func TestScanDemotesOnlyFilesystemsWithAWarmPool(t *testing.T) {
	fs := fsys.NewMem()
	fs.Mkdir("/dhome00")
	fs.Mkdir("/dhome01")
	old := time.Now().Add(-48 * time.Hour)
	fs.Seed("/dhome00/old.dat", 1, 4, []byte("0123456789"))
	fs.SetTimes("/dhome00/old.dat", old, old)
	fs.Seed("/dhome01/old.dat", 1, 5, []byte("0123456789"))
	fs.SetTimes("/dhome01/old.dat", old, old)
	cfg := loadPools(t, `
node_id: gw1
mount: /cern/home
cold_pool: cephfs_data_cold
mounts:
  - /dhome00
  - path: /dhome01
    cold_pool: none
policy:
  offline:
    min_bytes: 1
    access_age: 24h
`)
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.runScan(context.Background())
	raw, _, err := st.Get(context.Background(), record.FileKey(0, 4))
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateHot {
		t.Fatalf("dhome00 state %s", got.State)
	}
	if _, _, err := st.Get(context.Background(), record.FileKey(1, 5)); err == nil {
		t.Fatal("dhome01 demoted onto a disabled warm pool")
	}
}

func TestDemotionUsesTheFilesystemWarmPool(t *testing.T) {
	fs := fsys.NewMem()
	cfg := config.Config{
		NodeID: "gw1", Mount: "/cern/home", ColdPool: "cephfs_data_cold",
		Mounts:  []config.Mount{{Path: "/dhome00"}, {Path: "/dhome01"}},
		MinIdle: config.Duration(0),
		LockTTL: config.Duration(time.Minute),
		Policy:  config.PolicyConfig{Realtime: config.RealtimePolicy{MinBytes: 1}},
		Gateway: config.GatewayConfig{MaxTasks: 2},
	}
	const path = "/dhome00/a.dat"
	temp, hold := cfg.Scratch("/dhome00")
	if err := fs.EnsureCold(temp, hold, "dhome00_data_cold"); err != nil {
		t.Fatal(err)
	}
	fs.Seed(path, 1, 9, []byte("payload-bytes"))
	st := memstore.New()
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.observe(context.Background(), probe.Candidate{Path: path, Dev: 1, Inode: 9, Size: int64(len("payload-bytes"))})
	keys := ag.takePending(1)
	if len(keys) != 1 {
		t.Fatal(keys)
	}
	rec, rev, ok := ag.claim(context.Background(), keys[0])
	if !ok {
		t.Fatal("claim")
	}
	ag.runClaimed(context.Background(), keys[0], rec, rev)
	if got := fs.LayoutPool(path); got != "dhome00_data_cold" {
		t.Fatalf("pool %q", got)
	}
}

func TestTierPauseSkipsAutomaticWork(t *testing.T) {
	fs := fsys.NewMem()
	fs.Mkdir("/mnt")
	fs.Mkdir("/mnt/data")
	old := time.Now().Add(-48 * time.Hour)
	fs.Seed("/mnt/data/log-old.dat", 1, 4, []byte("0123456789"))
	fs.SetTimes("/mnt/data/log-old.dat", old, old)
	fs.Seed("/mnt/data/keep.dat", 1, 6, []byte("0123456789"))
	if err := fs.SetXattr("/mnt/data/keep.dat", archive.XattrArchive, "1"); err != nil {
		t.Fatal(err)
	}
	fs.Seed("/mnt/data/back.dat", 1, 7, []byte("x"))
	if err := fs.SetXattr("/mnt/data/back.dat", archive.XattrState, "archive"); err != nil {
		t.Fatal(err)
	}
	if err := fs.SetXattr("/mnt/data/back.dat", archive.XattrRecall, "capacity"); err != nil {
		t.Fatal(err)
	}
	fs.SetXattr("/mnt", "ceph.dir.rctime", "1.0")
	cfg := config.Config{
		NodeID: "gw1", Mount: "/mnt", HotPool: "hot", ColdPool: "cold",
		MinSize: 1, TempDir: "/mnt/.tiering/tmp", HoldDir: "/mnt/.tiering/hold",
		MinIdle: config.Duration(0), LockTTL: config.Duration(time.Minute),
		Gateway: config.GatewayConfig{MaxTasks: 2},
		Archive: config.ArchiveConfig{Endpoint: "root://eos:1094", Prefix: "/tape"},
		Policy: config.PolicyConfig{
			Realtime: config.RealtimePolicy{MinBytes: 1},
			Archive: config.ArchivePolicy{
				Enabled: true, MinBytes: 1, AccessAge: config.Duration(24 * time.Hour),
				ModifyAge: config.Duration(24 * time.Hour), Prefixes: []string{"data"}, Names: []string{"log-"},
			},
		},
	}
	st := memstore.New()
	ctx := context.Background()
	on := true
	if _, err := control.Apply(ctx, st, "gw1", time.Now(), control.Patch{TierPaused: &on}); err != nil {
		t.Fatal(err)
	}
	ag := New(cfg, st, fs, nil, nil, nil)
	ag.observe(ctx, probe.Candidate{Path: "/mnt/data/fresh.dat", Dev: 1, Inode: 3, Size: 100})
	if keys := ag.takePending(10); len(keys) != 0 {
		t.Fatalf("close path queued %v", keys)
	}
	ag.runScan(ctx)
	if _, _, err := st.Get(ctx, record.FileKey(0, 4)); err == nil {
		t.Fatal("archive policy queued a file while paused")
	}
	raw, _, err := st.Get(ctx, record.FileKey(0, 6))
	if err != nil {
		t.Fatal(err)
	}
	got, err := record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateArchive || !got.Manual {
		t.Fatalf("xattr archive %+v", got)
	}
	raw, _, err = st.Get(ctx, record.FileKey(0, 7))
	if err != nil {
		t.Fatal(err)
	}
	got, err = record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateRecall || got.RecallTo != "capacity" {
		t.Fatalf("recall %+v", got)
	}

	auto := record.File{Path: "/mnt/auto", Inode: 1, Dev: 1, Size: 10, State: record.StateHot, Seen: 1}
	buf, err := auto.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	autoKey := record.FileKey(0, 1)
	if _, err := st.Create(ctx, autoKey, buf); err != nil {
		t.Fatal(err)
	}
	ag.takePending(10)
	ag.enqueue(autoKey)
	ag.ctrlAt = time.Time{}
	ag.launch(ctx)
	raw, _, err = st.Get(ctx, autoKey)
	if err != nil {
		t.Fatal(err)
	}
	got, err = record.Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != record.StateHot || got.Owner != "" {
		t.Fatalf("automatic claim while paused: %+v", got)
	}
	if keys := ag.takePending(10); len(keys) != 1 || keys[0] != autoKey {
		t.Fatalf("pending %#v", keys)
	}
	hand := record.File{Path: "/mnt/hand", Inode: 2, Dev: 1, Size: 10, State: record.StateHot, Manual: true, Seen: 1}
	buf, err = hand.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := ag.claim(ctx, record.FileKey(0, 6)); !ok {
		t.Fatal("user archive was not claimed")
	}
	if _, err := st.Create(ctx, record.FileKey(0, 2), buf); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := ag.claim(ctx, record.FileKey(0, 2)); !ok {
		t.Fatal("manual migrate was not claimed")
	}
	if _, _, ok := ag.claim(ctx, record.FileKey(0, 7)); !ok {
		t.Fatal("recall was not claimed")
	}
}

func loadPools(t *testing.T, y string) config.Config {
	t.Helper()
	var cfg config.Config
	if err := yaml.Unmarshal([]byte(y), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.ApplyDefaults()
	return cfg
}
