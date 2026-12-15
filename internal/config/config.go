// Package config loads the per-gateway YAML file.
package config

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"cephfs-tiering/internal/archive"
	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/policy"
)

// BackupConfig runs hpack once per directory at Level under the mount.
// SquashFS images stay in ArchiveDir, which is a local directory or a
// root:// or s3:// prefix. A URI is passed to hpack and hmerge with --remote.
// ZIP volumes go to ZipPrefix on CTA. Incrementals reference the current
// full in ArchiveDir, so any gateway that can read that location can run
// the next one. Keep is how many incrementals are retained. FullRatio is the
// fraction of that full's SquashFS image plus ZIP payload above which hmerge
// builds a new full. 0.2 means a fifth.
type BackupConfig struct {
	Enabled    bool     `yaml:"enabled"`
	Level      int      `yaml:"level"`
	Interval   Duration `yaml:"interval"`
	Keep       int      `yaml:"keep"`
	FullRatio  float64  `yaml:"full_ratio"`
	MaxTasks   int      `yaml:"max_tasks"`
	Bin        string   `yaml:"bin"`
	MergeBin   string   `yaml:"merge_bin"`
	ArchiveDir string   `yaml:"archive_dir"`
	ZipPrefix  string   `yaml:"zip_prefix"`
	// VolumeSize is passed to hpack as --volume-size. Empty becomes 10G.
	VolumeSize string `yaml:"volume_size"`
	MinSize    int64  `yaml:"min_size"`
	// Token is an optional cold-storage bearer. When set, hpack and hmerge
	// are given --authz=<token>, which they append to each ZIP URL. It is
	// not written into archive.json.
	Token string `yaml:"token"`
}

// DashboardConfig is the HTTPS page on this gateway. Enabled is on when the
// field is omitted. The password defaults to adminsecret until it is changed.
type DashboardConfig struct {
	Enabled  *bool  `yaml:"enabled"`
	Listen   string `yaml:"listen"`
	Cert     string `yaml:"cert"`
	Key      string `yaml:"key"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
}

// On reports whether the dashboard should listen. An omitted enabled field
// starts it.
func (d DashboardConfig) On() bool {
	if d.Enabled == nil {
		return true
	}
	return *d.Enabled
}

type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

func (d Duration) D() time.Duration { return time.Duration(d) }

type GatewayConfig struct {
	MaxTasks       int   `yaml:"max_tasks"`
	MaxBytesPerSec int64 `yaml:"max_bytes_per_sec"`
	MaxFilesPerSec int64 `yaml:"max_files_per_sec"`
}

type GlobalConfig struct {
	MaxBytesPerSec int64 `yaml:"max_bytes_per_sec"`
	MaxFilesPerSec int64 `yaml:"max_files_per_sec"`
}

type NATSConfig struct {
	Listen           string   `yaml:"listen"`
	Port             int      `yaml:"port"`
	ClusterName      string   `yaml:"cluster_name"`
	ClusterAdvertise string   `yaml:"cluster_advertise"`
	StoreDir         string   `yaml:"store_dir"`
	Peers            []string `yaml:"peers"`
	// User and Password are required on every gateway once the client port
	// is not loopback-only or peers lists a cluster. TLSCert, TLSKey, and
	// TLSCA are the mutual-TLS files for that same case.
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	TLSCert  string `yaml:"tls_cert"`
	TLSKey   string `yaml:"tls_key"`
	TLSCA    string `yaml:"tls_ca"`
}

// PolicyConfig selects files for the close path, the fullness trigger, and
// the offline walk. Hot extensions never migrate. An empty cold list allows
// every other extension. Prefixes select subtrees relative to each CephFS
// mount. Empty and "/" are the whole mount.
type PolicyConfig struct {
	HotExtensions  []string       `yaml:"hot_extensions"`
	ColdExtensions []string       `yaml:"cold_extensions"`
	Prefixes       []string       `yaml:"prefixes"`
	Realtime       RealtimePolicy `yaml:"realtime"`
	Fullness       FullnessPolicy `yaml:"fullness"`
	Offline        OfflinePolicy  `yaml:"offline"`
	Archive        ArchivePolicy  `yaml:"archive"`
}

// ArchiveConfig is the tape endpoint. UID and GID own a sealed file.
// MaxTasks is this gateway's cap. GlobalTasks is split across live gateways;
// zero means each gateway uses its own cap.
type ArchiveConfig struct {
	Endpoint    string `yaml:"endpoint"`
	Prefix      string `yaml:"prefix"`
	UID         int    `yaml:"uid"`
	GID         int    `yaml:"gid"`
	MaxTasks    int    `yaml:"max_tasks"`
	GlobalTasks int    `yaml:"global_tasks"`
	Bin         string `yaml:"bin"`
	// Checksum is the xrdcp checksum compared on every transfer.
	// Defaults to adler32; "none" turns the check off.
	Checksum string `yaml:"checksum"`
	// Token is an optional cold-storage bearer. When set, every tape URL
	// passed to xrdcp gains ?authz=<token>. It is not written onto the file.
	Token string `yaml:"token"`
}

// ArchivePolicy selects files for tape. AccessAge, ModifyAge, size, prefixes,
// and names are combined: every constraint that is set must match. Zero ages
// and empty lists are not constraints. With nothing set, no file is selected
// and only an xattr or the CLI queues one.
type ArchivePolicy struct {
	Enabled   bool     `yaml:"enabled"`
	MinBytes  int64    `yaml:"min_bytes"`
	AccessAge Duration `yaml:"access_age"`
	ModifyAge Duration `yaml:"modify_age"`
	Prefixes  []string `yaml:"prefixes"`
	Names     []string `yaml:"names"`
}

// RealtimePolicy is the close-path size cutoff. Files at least MinBytes are
// queued when the probe sees them close. Zero uses min_size.
type RealtimePolicy struct {
	MinBytes int64 `yaml:"min_bytes"`
}

// FullnessPolicy lowers the size cutoff while the mount is at least Percent
// full, so large files move before the volume returns ENOSPC. Percent 0
// disables the trigger.
type FullnessPolicy struct {
	Percent  float64 `yaml:"percent"`
	MinBytes int64   `yaml:"min_bytes"`
}

// OfflinePolicy is the optional tree walk. AccessAge and ModifyAge are
// independent: a file qualifies when it is old enough on either enabled
// clock. Zero disables that clock. With both zero, name and size are enough.
// Extensions set here are added to the shared hot list. A non-empty cold
// list replaces the shared allow-list for the walk only.
type OfflinePolicy struct {
	Enabled        bool     `yaml:"enabled"`
	Interval       Duration `yaml:"interval"`
	MinBytes       int64    `yaml:"min_bytes"`
	AccessAge      Duration `yaml:"access_age"`
	ModifyAge      Duration `yaml:"modify_age"`
	HotExtensions  []string `yaml:"hot_extensions"`
	ColdExtensions []string `yaml:"cold_extensions"`
	// Reconcile moves a file whose layout pool disagrees with this policy.
	// A cold file the policy wants hot is promoted. A hot file the policy
	// wants cold is demoted. Promotion is skipped while the mount is over
	// the fullness threshold.
	Reconcile bool `yaml:"reconcile"`
}

// Mount is one CephFS. A YAML string is the mount path. An object can name
// that filesystem's pools. cold_pool: none disables its warm tier.
type Mount struct {
	Path     string
	HotPool  string
	ColdPool string
	hotSet   bool
	warmSet  bool
}

func (m *Mount) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		var path string
		if err := n.Decode(&path); err != nil {
			return err
		}
		*m = Mount{Path: path}
		return nil
	}
	var raw struct {
		Path     string  `yaml:"path"`
		HotPool  *string `yaml:"hot_pool"`
		ColdPool *string `yaml:"cold_pool"`
	}
	if err := n.Decode(&raw); err != nil {
		return err
	}
	*m = Mount{Path: raw.Path}
	if raw.HotPool != nil {
		m.HotPool = *raw.HotPool
		m.hotSet = true
	}
	if raw.ColdPool != nil {
		m.ColdPool = *raw.ColdPool
		m.warmSet = true
	}
	return nil
}

// Config is one gateway's settings. A zero byte or file rate means unlimited.
// include_rewrites defaults to false, so only files seen being created are queued.
// Mount is the exported tree. Mounts lists the CephFS mount points behind it
// when letter directories of Mount are bind mounts. Rename cannot cross from
// a bind mount onto another mount point, so each CephFS mount keeps its own
// .tiering directory.
//
// HotPool and ColdPool are the pool names when this process has one CephFS.
// ColdPool "none" or "disabled" turns that warm tier off. With several
// mounts, /dhome00 uses hot pool dhome00_data and warm pool dhome00_data_cold
// unless that mount names its own. A disabled warm pool rejects policy
// migration onto the warm tier.
type Config struct {
	NodeID          string          `yaml:"node_id"`
	Mount           string          `yaml:"mount"`
	Mounts          []Mount         `yaml:"mounts"`
	HotPool         string          `yaml:"hot_pool"`
	ColdPool        string          `yaml:"cold_pool"`
	TempDir         string          `yaml:"temp_dir"`
	HoldDir         string          `yaml:"hold_dir"`
	Probe           string          `yaml:"probe"`
	ProbeObject     string          `yaml:"probe_object"`
	IncludeRewrites bool            `yaml:"include_rewrites"`
	MinSize         int64           `yaml:"min_size"`
	MinIdle         Duration        `yaml:"min_idle"`
	StableWindow    Duration        `yaml:"stable_window"`
	LockTTL         Duration        `yaml:"lock_ttl"`
	OrphanAfter     Duration        `yaml:"orphan_after"`
	MaxAttempts     int             `yaml:"max_attempts"`
	Gateway         GatewayConfig   `yaml:"gateway"`
	Global          GlobalConfig    `yaml:"global"`
	Policy          PolicyConfig    `yaml:"policy"`
	Archive         ArchiveConfig   `yaml:"archive"`
	Backup          BackupConfig    `yaml:"backup"`
	Dashboard       DashboardConfig `yaml:"dashboard"`
	NATS            NATSConfig      `yaml:"nats"`
}

func Load(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return Config{}, err
	}
	if err := cfg.expandHostname(); err != nil {
		return Config{}, err
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// lookupHostname is the machine name. Tests replace it.
var lookupHostname = os.Hostname

// expandHostname replaces ${hostname} with this machine's short name, the
// part before the first dot. The same file can then name every gateway.
func (c *Config) expandHostname() error {
	if !strings.Contains(c.NodeID, "${hostname}") && !strings.Contains(c.NATS.ClusterAdvertise, "${hostname}") {
		return nil
	}
	full, err := lookupHostname()
	if err != nil {
		return fmt.Errorf("hostname: %w", err)
	}
	short := full
	if i := strings.IndexByte(full, '.'); i >= 0 {
		short = full[:i]
	}
	if short == "" {
		return fmt.Errorf("hostname %q has no short name", full)
	}
	c.NodeID = strings.ReplaceAll(c.NodeID, "${hostname}", short)
	c.NATS.ClusterAdvertise = strings.ReplaceAll(c.NATS.ClusterAdvertise, "${hostname}", short)
	return nil
}

func (c *Config) ApplyDefaults() {
	if c.Probe == "" {
		c.Probe = "auto"
	}
	if c.Mount != "" {
		c.Mount = filepath.Clean(c.Mount)
	}
	for i, m := range c.Mounts {
		c.Mounts[i].Path = filepath.Clean(m.Path)
	}
	if len(c.Mounts) == 0 {
		if c.TempDir == "" && c.Mount != "" {
			c.TempDir = filepath.Join(c.Mount, ".tiering", "tmp")
		}
		if c.HoldDir == "" && c.Mount != "" {
			c.HoldDir = filepath.Join(c.Mount, ".tiering", "hold")
		}
	}
	if c.MinIdle == 0 {
		c.MinIdle = Duration(30 * time.Second)
	}
	if c.StableWindow == 0 {
		c.StableWindow = Duration(2 * time.Second)
	}
	if c.LockTTL == 0 {
		c.LockTTL = Duration(30 * time.Second)
	}
	if c.OrphanAfter == 0 {
		c.OrphanAfter = Duration(15 * time.Second)
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 8
	}
	if c.Gateway.MaxTasks == 0 {
		c.Gateway.MaxTasks = 2
	}
	if c.NATS.Listen == "" {
		c.NATS.Listen = "127.0.0.1"
	}
	if c.NATS.Port == 0 {
		c.NATS.Port = 4222
	}
	if c.NATS.ClusterName == "" {
		c.NATS.ClusterName = "cephfs-tiering"
	}
	if c.NATS.StoreDir == "" {
		c.NATS.StoreDir = "/var/lib/cephfs-tiering/jetstream"
	}
	if (c.Policy.Offline.Enabled || c.Policy.Archive.Enabled) && c.Policy.Offline.Interval == 0 {
		c.Policy.Offline.Interval = Duration(24 * time.Hour)
	}
	if c.Archive.MaxTasks == 0 {
		c.Archive.MaxTasks = 1
	}
	if c.Archive.Checksum == "" {
		c.Archive.Checksum = "adler32"
	}
	if c.Archive.Bin == "" {
		c.Archive.Bin = "xrdcp"
	}
	if c.Backup.Bin == "" {
		c.Backup.Bin = "hpack"
	}
	if c.Backup.MergeBin == "" {
		c.Backup.MergeBin = "hmerge"
	}
	if c.Backup.ArchiveDir == "" {
		c.Backup.ArchiveDir = "/var/lib/cephfs-tiering/backup"
	}
	if strings.TrimSpace(c.Backup.VolumeSize) == "" {
		c.Backup.VolumeSize = "10G"
	}
	c.dashboardDefaults()
	if !c.Backup.Enabled {
		return
	}
	if c.Backup.Level == 0 {
		c.Backup.Level = 4
	}
	if c.Backup.Interval == 0 {
		c.Backup.Interval = Duration(24 * time.Hour)
	}
	if c.Backup.FullRatio == 0 {
		c.Backup.FullRatio = 0.2
	}
	if c.Backup.Keep == 0 {
		c.Backup.Keep = 30
	}
	if c.Backup.MaxTasks == 0 {
		c.Backup.MaxTasks = 1
	}
	if c.Backup.MinSize == 0 {
		c.Backup.MinSize = 1 << 20
	}
}

func (c *Config) dashboardDefaults() {
	if c.Dashboard.Listen == "" {
		c.Dashboard.Listen = ":8443"
	}
	if c.Dashboard.User == "" {
		c.Dashboard.User = "admin"
	}
	if c.Dashboard.Password == "" {
		c.Dashboard.Password = "adminsecret"
	}
	if c.Dashboard.Cert == "" {
		c.Dashboard.Cert = "/var/lib/cephfs-tiering/dashboard.crt"
	}
	if c.Dashboard.Key == "" {
		c.Dashboard.Key = "/var/lib/cephfs-tiering/dashboard.key"
	}
}

// ArchiveRule is the tape selection rule.
func (c Config) ArchiveRule() archive.Rule {
	p := c.Policy.Archive
	return archive.Rule{
		MinBytes: p.MinBytes, AccessAge: p.AccessAge.D(), ModifyAge: p.ModifyAge.D(),
		Prefixes: p.Prefixes, Names: p.Names, Endpoint: c.Archive.Endpoint,
	}
}

// RealtimeSet is the close-path rule. While the mount is over the fullness
// threshold the size cutoff drops to the fullness floor.
func (c Config) RealtimeSet(full bool) policy.Set {
	min := floorBytes(c.MinSize, c.Policy.Realtime.MinBytes)
	if full {
		urgent := floorBytes(c.MinSize, c.Policy.Fullness.MinBytes)
		if urgent < min {
			min = urgent
		}
	}
	return policy.Set{
		Hot: c.Policy.HotExtensions, Cold: c.Policy.ColdExtensions, MinBytes: min,
		Prefixes: c.policyPrefixes(),
	}
}

// OfflineSet is the tree-walk rule. While the mount is over the fullness
// threshold, age is ignored and the size cutoff drops to the fullness floor.
func (c Config) OfflineSet(full bool) policy.Set {
	hot := append([]string{}, c.Policy.HotExtensions...)
	hot = append(hot, c.Policy.Offline.HotExtensions...)
	cold := c.Policy.ColdExtensions
	if len(c.Policy.Offline.ColdExtensions) > 0 {
		cold = c.Policy.Offline.ColdExtensions
	}
	min := floorBytes(c.MinSize, c.Policy.Offline.MinBytes)
	access := c.Policy.Offline.AccessAge.D()
	modify := c.Policy.Offline.ModifyAge.D()
	if full {
		urgent := floorBytes(c.MinSize, c.Policy.Fullness.MinBytes)
		if urgent < min {
			min = urgent
		}
		access, modify = 0, 0
	}
	return policy.Set{
		Hot: hot, Cold: cold, MinBytes: min, AccessAge: access, ModifyAge: modify,
		Prefixes: c.policyPrefixes(), Reconcile: c.Policy.Offline.Reconcile,
	}
}

// policyPrefixes is the subtree list for the disk tiers. A config that
// fails validation matches nothing, so a bad prefix cannot demote the tree.
func (c Config) policyPrefixes() []string {
	prefs, err := policy.Prefixes(c.Policy.Prefixes)
	if err != nil {
		return []string{"\x00"}
	}
	return prefs
}

func floorBytes(floor, configured int64) int64 {
	if configured <= 0 {
		return floor
	}
	if floor > 0 && configured < floor {
		return floor
	}
	return configured
}

var nodeIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func (c Config) Validate() error {
	if !nodeIDPattern.MatchString(c.NodeID) {
		return fmt.Errorf("node_id %q must match %s", c.NodeID, nodeIDPattern)
	}
	if c.Mount == "" {
		return fmt.Errorf("mount is required")
	}
	if c.ColdPool == "" {
		return fmt.Errorf("cold_pool is required")
	}
	if len(c.Mounts) == 0 {
		if !under(c.Mount, c.TempDir) || !under(c.Mount, c.HoldDir) {
			return fmt.Errorf("temp_dir and hold_dir must be on the mount")
		}
	} else {
		if c.TempDir != "" || c.HoldDir != "" {
			return fmt.Errorf("temp_dir and hold_dir follow each entry of mounts")
		}
		seen := map[string]bool{}
		names := map[string]string{}
		for _, m := range c.Mounts {
			if m.Path == "" || !filepath.IsAbs(m.Path) {
				return fmt.Errorf("mounts entry %q must be an absolute path", m.Path)
			}
			if seen[m.Path] {
				return fmt.Errorf("mounts entry %q is repeated", m.Path)
			}
			seen[m.Path] = true
			base := filepath.Base(m.Path)
			if prev, ok := names[base]; ok {
				return fmt.Errorf("mounts %q and %q share the name %q, which names their tape directory", prev, m.Path, base)
			}
			names[base] = m.Path
		}
	}
	switch c.Probe {
	case "auto", "ebpf", "fanotify", "none":
	default:
		return fmt.Errorf("probe %q is not auto, ebpf, fanotify, or none", c.Probe)
	}
	if len(c.NATS.Peers) >= 2 && c.NATS.ClusterAdvertise == "" {
		return fmt.Errorf("cluster_advertise is required when peers are set")
	}
	if c.natsExposed() {
		if c.NATS.User == "" || c.NATS.Password == "" {
			return fmt.Errorf("nats.user and nats.password are required when the client port or the cluster is reachable")
		}
		if c.NATS.TLSCert == "" || c.NATS.TLSKey == "" || c.NATS.TLSCA == "" {
			return fmt.Errorf("nats.tls_cert, nats.tls_key, and nats.tls_ca are required when the client port or the cluster is reachable")
		}
	}
	if c.Gateway.MaxTasks < 1 {
		return fmt.Errorf("gateway.max_tasks must be at least 1")
	}
	if c.MinSize < 0 || c.Policy.Realtime.MinBytes < 0 || c.Policy.Fullness.MinBytes < 0 || c.Policy.Offline.MinBytes < 0 {
		return fmt.Errorf("byte thresholds must be >= 0")
	}
	if p := c.Policy.Fullness.Percent; p < 0 || p > 100 {
		return fmt.Errorf("policy.fullness.percent must be between 0 and 100")
	}
	if c.Policy.Offline.Interval < 0 || c.Policy.Offline.AccessAge < 0 || c.Policy.Offline.ModifyAge < 0 {
		return fmt.Errorf("policy durations must be >= 0")
	}
	if _, err := policy.Prefixes(c.Policy.Prefixes); err != nil {
		return err
	}
	if c.Policy.Archive.MinBytes < 0 || c.Policy.Archive.AccessAge < 0 || c.Policy.Archive.ModifyAge < 0 {
		return fmt.Errorf("archive policy thresholds must be >= 0")
	}
	if c.Archive.GlobalTasks < 0 || c.Archive.MaxTasks < 1 {
		return fmt.Errorf("archive task counts must be >= 0, and max_tasks at least 1")
	}
	if c.Policy.Archive.Enabled && c.Archive.Endpoint == "" {
		return fmt.Errorf("archive.endpoint is required when policy.archive is enabled")
	}
	if c.Archive.Endpoint != "" && !strings.Contains(c.Archive.Endpoint, "://") {
		return fmt.Errorf("archive.endpoint must be an XRootD URL")
	}
	if c.Archive.Endpoint != "" && c.Archive.UID == 0 && c.Archive.GID == 0 {
		return fmt.Errorf("archive.uid and archive.gid must name the ontape account")
	}
	if c.Backup.Enabled {
		if c.Backup.Level < 1 {
			return fmt.Errorf("backup.level must be at least 1")
		}
		if c.Backup.Interval <= 0 {
			return fmt.Errorf("backup.interval must be > 0")
		}
		if c.Backup.FullRatio <= 0 || c.Backup.FullRatio > 1 {
			return fmt.Errorf("backup.full_ratio must be in (0, 1]")
		}
		if c.Backup.Keep < 1 {
			return fmt.Errorf("backup.keep must be at least 1")
		}
		if c.Backup.MaxTasks < 1 {
			return fmt.Errorf("backup.max_tasks must be at least 1")
		}
		if c.Backup.MinSize < 0 {
			return fmt.Errorf("backup.min_size must be >= 0")
		}
		if !validVolumeSize(c.Backup.VolumeSize) {
			return fmt.Errorf("backup.volume_size must be a size such as 10G, 512M, or a byte count")
		}
		if err := c.archiveDir(); err != nil {
			return err
		}
		if !strings.Contains(c.Backup.ZipPrefix, "://") {
			return fmt.Errorf("backup.zip_prefix must be an XRootD URL")
		}
	}
	if c.Dashboard.On() {
		if c.Dashboard.Listen == "" {
			return fmt.Errorf("dashboard.listen is required")
		}
		if c.Dashboard.User == "" || c.Dashboard.Password == "" {
			return fmt.Errorf("dashboard.user and dashboard.password are required")
		}
		if c.Dashboard.Cert == "" || c.Dashboard.Key == "" {
			return fmt.Errorf("dashboard.cert and dashboard.key are required")
		}
	}
	return nil
}

// poolDisabled reports the cold_pool sentinels that turn a warm tier off.
func poolDisabled(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "none", "disabled":
		return true
	default:
		return false
	}
}

// Pools reports the hot and warm pool for the CephFS mounted at mount.
// Warm is empty when that filesystem's warm tier is disabled. Policy
// migration onto an empty warm pool is rejected.
//
// One filesystem uses hot_pool and cold_pool. Several filesystems each
// use <name>_data and <name>_data_cold, so /dhome00 uses dhome00_data
// and dhome00_data_cold. A mount's own hot_pool or cold_pool replaces
// that default. cold_pool: none disables the warm pool.
func (c Config) Pools(mount string) (hot, warm string) {
	mount = filepath.Clean(mount)
	multi := len(c.Mounts) > 1
	var spec *Mount
	for i := range c.Mounts {
		if filepath.Clean(c.Mounts[i].Path) == mount {
			spec = &c.Mounts[i]
			break
		}
	}
	if spec != nil && spec.hotSet {
		hot = spec.HotPool
	} else if multi {
		hot = filepath.Base(mount) + "_data"
	} else {
		hot = c.HotPool
	}
	if spec != nil && spec.warmSet {
		if !poolDisabled(spec.ColdPool) && spec.ColdPool != "" {
			warm = spec.ColdPool
		}
		return hot, warm
	}
	if poolDisabled(c.ColdPool) {
		return hot, ""
	}
	if multi {
		return hot, filepath.Base(mount) + "_data_cold"
	}
	return hot, c.ColdPool
}

// CephMounts is the list of CephFS mount points this process renames on.
// Without mounts, that is the single export.
func (c Config) CephMounts() []string {
	if len(c.Mounts) > 0 {
		out := make([]string, len(c.Mounts))
		for i, m := range c.Mounts {
			out[i] = m.Path
		}
		return out
	}
	if c.Mount != "" {
		return []string{c.Mount}
	}
	return nil
}

// Scratch is the temp and hold directories on vol. With one mount these are
// temp_dir and hold_dir. With mounts, each CephFS gets <vol>/.tiering.
func (c Config) Scratch(vol string) (temp, hold string) {
	if len(c.Mounts) == 0 && c.TempDir != "" {
		return c.TempDir, c.HoldDir
	}
	return filepath.Join(vol, ".tiering", "tmp"), filepath.Join(vol, ".tiering", "hold")
}

// archiveDir accepts a path outside every CephFS, or a root:// or s3://
// prefix. A directory on a mount is accepted when it already contains
// .nobackup, which tells hpack to skip it. The mount itself is not a
// backup directory. A remote prefix is not cleaned: filepath.Clean would
// collapse the double slash in root://.
func (c Config) archiveDir() error {
	dir := strings.TrimSpace(c.Backup.ArchiveDir)
	if backup.Remote(dir) {
		return nil
	}
	dir = filepath.Clean(dir)
	if dir == "" || dir == "." {
		return fmt.Errorf("backup.archive_dir must be outside the mount, or a directory on the mount that contains .nobackup")
	}
	if !c.outsideVolumes(dir) {
		if c.volumeRoot(dir) {
			return fmt.Errorf("backup.archive_dir must be a directory on the mount, not the mount itself")
		}
		if _, err := os.Stat(filepath.Join(dir, ".nobackup")); err != nil {
			return fmt.Errorf("backup.archive_dir on the mount must contain a .nobackup file")
		}
	}
	return nil
}

func (c Config) volumeRoot(path string) bool {
	path = filepath.Clean(path)
	if c.Mount != "" && filepath.Clean(c.Mount) == path {
		return true
	}
	for _, m := range c.Mounts {
		if filepath.Clean(m.Path) == path {
			return true
		}
	}
	return false
}

func (c Config) outsideVolumes(path string) bool {
	if c.Mount != "" && under(c.Mount, path) {
		return false
	}
	for _, m := range c.Mounts {
		if under(m.Path, path) {
			return false
		}
	}
	return true
}

// natsExposed reports whether a client off this machine can open a NATS port.
func (c Config) natsExposed() bool {
	if len(c.NATS.Peers) >= 2 {
		return true
	}
	host := c.NATS.Listen
	if host == "" || host == "localhost" {
		return false
	}
	ip := net.ParseIP(host)
	return ip == nil || !ip.IsLoopback()
}

// ClientURL is the local NATS client address used by status and enqueue.
func (c Config) ClientURL() string {
	host := c.NATS.Listen
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("nats://%s:%d", host, c.NATS.Port)
}

// validVolumeSize accepts the forms hpack parses for --volume-size:
// a byte count, or a count with a K, M, G, or T suffix.
func validVolumeSize(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 || (i < len(s) && i+1 != len(s)) {
		return false
	}
	if i == len(s) {
		return true
	}
	switch s[i] {
	case 'K', 'k', 'M', 'm', 'G', 'g', 'T', 't':
		return true
	default:
		return false
	}
}

func under(root, path string) bool {
	root = filepath.Clean(root)
	path = filepath.Clean(path)
	if path == root {
		return true
	}
	sep := string(os.PathSeparator)
	return strings.HasPrefix(path, root+sep)
}
