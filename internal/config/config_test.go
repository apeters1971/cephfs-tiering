package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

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
		Mounts: []Mount{{Path: "/ceph/fs1"}, {Path: "/ceph/fs2"}},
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
		Mounts: []Mount{{Path: "/a/data"}, {Path: "/b/data"}},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err == nil {
		t.Fatal("two mounts named data would share a tape directory")
	}
}

func TestMountsRejectASharedTempDir(t *testing.T) {
	cfg := Config{
		NodeID: "gw-1", Mount: "/cern/home", ColdPool: "cold",
		Mounts:  []Mount{{Path: "/ceph/fs1"}},
		TempDir: "/ceph/fs1/.tiering/tmp",
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected temp_dir to be rejected")
	}
}

func TestSeveralFilesystemsUseDistinctPools(t *testing.T) {
	cfg := unmarshalConfig(t, `
node_id: gw-1
mount: /cern/home
hot_pool: cephfs_data
cold_pool: cephfs_data_cold
mounts:
  - /dhome00
  - /dhome01
  - path: /dhome02
    cold_pool: none
  - path: /dhome03
    hot_pool: special
    cold_pool: dhome03_hdd
`)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	assertPools(t, cfg, "/dhome00", "dhome00_data", "dhome00_data_cold")
	assertPools(t, cfg, "/dhome01", "dhome01_data", "dhome01_data_cold")
	assertPools(t, cfg, "/dhome02", "dhome02_data", "")
	assertPools(t, cfg, "/dhome03", "special", "dhome03_hdd")
}

func TestDisabledWarmPoolIsRejectedByName(t *testing.T) {
	for _, name := range []string{"none", "disabled", "NONE"} {
		cfg := Config{
			NodeID: "gw-1", Mount: "/cern/home", ColdPool: name,
			Mounts: []Mount{{Path: "/dhome00"}, {Path: "/dhome04"}},
		}
		cfg.ApplyDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		_, warm := cfg.Pools("/dhome00")
		if warm != "" {
			t.Fatalf("cold_pool %q left warm pool %q", name, warm)
		}
		if hot, _ := cfg.Pools("/dhome04"); hot != "dhome04_data" {
			t.Fatalf("hot pool %s", hot)
		}
	}
}

func TestSubtreePrefixValidation(t *testing.T) {
	ok := Config{NodeID: "gw-1", Mount: "/mnt", ColdPool: "cold", Policy: PolicyConfig{Prefixes: []string{"/", "a/alice"}}}
	ok.ApplyDefaults()
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	if prefs := ok.policyPrefixes(); len(prefs) != 0 {
		t.Fatalf("slash selects the whole mount, got %v", prefs)
	}
	narrow := ok
	narrow.Policy.Prefixes = []string{"/a/alice/"}
	if prefs := narrow.policyPrefixes(); len(prefs) != 1 || prefs[0] != "a/alice" {
		t.Fatalf("prefix %v", prefs)
	}
	bad := ok
	bad.Policy.Prefixes = []string{strings.Repeat("a", 257)}
	if err := bad.Validate(); err == nil {
		t.Fatal("a prefix longer than 256 bytes must be rejected")
	}
}

func TestOneFilesystemKeepsConfiguredPools(t *testing.T) {
	cfg := Config{NodeID: "gw-1", Mount: "/mnt", HotPool: "hot", ColdPool: "cold"}
	cfg.ApplyDefaults()
	hot, warm := cfg.Pools("/mnt")
	if hot != "hot" || warm != "cold" {
		t.Fatalf("pools %s %s", hot, warm)
	}
	cfg.ColdPool = "none"
	if _, warm := cfg.Pools("/mnt"); warm != "" {
		t.Fatalf("warm %q", warm)
	}
}

func TestArchiveDirOnTheMountNeedsNoBackup(t *testing.T) {
	root := t.TempDir()
	mount := filepath.Join(root, "home")
	images := filepath.Join(mount, "images")
	if err := os.MkdirAll(images, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		NodeID: "gw-1", Mount: mount, ColdPool: "cold",
		Backup: BackupConfig{
			Enabled: true, Level: 2, Interval: Duration(1),
			FullRatio: 0.5, MaxTasks: 1, MinSize: 1,
			ArchiveDir: images, ZipPrefix: "root://eos:1094//tape",
		},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err == nil {
		t.Fatal("a directory on the mount without .nobackup was accepted")
	}
	if err := os.WriteFile(filepath.Join(images, ".nobackup"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Backup.VolumeSize != "10G" {
		t.Fatalf("volume size %q", cfg.Backup.VolumeSize)
	}
	cfg.Backup.VolumeSize = "10GB"
	if err := cfg.Validate(); err == nil {
		t.Fatal("accepted a volume size hpack cannot parse")
	}
	cfg.Backup.VolumeSize = "10G"
	cfg.Backup.ArchiveDir = mount
	if err := os.WriteFile(filepath.Join(mount, ".nobackup"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("the mount itself was accepted as the image directory")
	}
}

func TestRemoteArchiveDirNeedsNoLocalDirectory(t *testing.T) {
	cfg := Config{
		NodeID: "gw-1", Mount: t.TempDir(), ColdPool: "cold",
		Backup: BackupConfig{
			Enabled: true, Level: 2, Interval: Duration(1),
			FullRatio: 0.5, MaxTasks: 1, MinSize: 1,
			ArchiveDir: "root://eos.example.org//eos/meta/",
			ZipPrefix:  "s3://bulk-bucket/hpack/",
		},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Backup.ArchiveDir != "root://eos.example.org//eos/meta/" {
		t.Fatal(cfg.Backup.ArchiveDir)
	}
}

func TestBackupDefaultsKeepThirtyDaysAndMergeAtAFifth(t *testing.T) {
	cfg := Config{
		NodeID: "gw-1", Mount: t.TempDir(), ColdPool: "cold",
		Backup: BackupConfig{
			Enabled:    true,
			ArchiveDir: t.TempDir(),
			ZipPrefix:  "root://eos:1094//tape",
		},
	}
	cfg.ApplyDefaults()
	if cfg.Backup.Keep != 30 || cfg.Backup.FullRatio != 0.2 {
		t.Fatalf("backup %+v", cfg.Backup)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func unmarshalConfig(t *testing.T, y string) Config {
	t.Helper()
	var cfg Config
	if err := yaml.Unmarshal([]byte(y), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.ApplyDefaults()
	return cfg
}

func assertPools(t *testing.T, cfg Config, mount, hot, warm string) {
	t.Helper()
	gotHot, gotWarm := cfg.Pools(mount)
	if gotHot != hot || gotWarm != warm {
		t.Fatalf("%s pools %s %s, want %s %s", mount, gotHot, gotWarm, hot, warm)
	}
}
