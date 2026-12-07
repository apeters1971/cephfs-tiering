package agent

import (
	"context"
	"testing"
	"time"

	"cephfs-tiering/internal/config"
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
	raw, _, err := st.Get(context.Background(), record.FileKey(1, 9))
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
