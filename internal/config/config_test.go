package config

import "testing"

func TestSingleMountKeepsOneScratchDir(t *testing.T) {
	cfg := Config{NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold"}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.TempDir != "/mnt/.tiering/tmp" || cfg.HoldDir != "/mnt/.tiering/hold" {
		t.Fatalf("scratch %s %s", cfg.TempDir, cfg.HoldDir)
	}
	temp, hold := cfg.Scratch("/mnt")
	if temp != cfg.TempDir || hold != cfg.HoldDir {
		t.Fatalf("scratch %s %s", temp, hold)
	}
}

func TestMountsPutScratchOnEachCephFS(t *testing.T) {
	cfg := Config{
		NodeID: "gw-1", Mount: "/cern/home", ColdPool: "cold",
		Mounts: []string{"/ceph/fs1", "/ceph/fs2"},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.TempDir != "" || cfg.HoldDir != "" {
		t.Fatalf("scratch was set: %s %s", cfg.TempDir, cfg.HoldDir)
	}
	temp, hold := cfg.Scratch("/ceph/fs1")
	if temp != "/ceph/fs1/.tiering/tmp" || hold != "/ceph/fs1/.tiering/hold" {
		t.Fatalf("scratch %s %s", temp, hold)
	}
	if len(cfg.CephMounts()) != 2 {
		t.Fatalf("mounts %v", cfg.CephMounts())
	}
}

func TestMountsNeedDistinctTapeNames(t *testing.T) {
	cfg := Config{
		NodeID: "gw-1", Mount: "/cern/home", ColdPool: "cold",
		Mounts: []string{"/a/data", "/b/data"},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err == nil {
		t.Fatal("two mounts named data would share a tape directory")
	}
}

func TestMountsRejectASharedTempDir(t *testing.T) {
	cfg := Config{
		NodeID: "gw-1", Mount: "/cern/home", ColdPool: "cold",
		Mounts:  []string{"/ceph/fs1"},
		TempDir: "/ceph/fs1/.tiering/tmp",
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected temp_dir to be rejected")
	}
}
