package dash

import (
	"strings"
	"time"

	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/policy"
	"cephfs-tiering/internal/version"
)

// ConfigView is the configuration this gateway loaded, safe to show.
// Passwords and the tape token are omitted.
type ConfigView struct {
	Version         string       `json:"version"`
	NodeID          string       `json:"node_id"`
	Mount           string       `json:"mount"`
	Probe           string       `json:"probe"`
	ProbeObject     string       `json:"probe_object,omitempty"`
	IncludeRewrites bool         `json:"include_rewrites"`
	MinSize         int64        `json:"min_size"`
	MinIdle         string       `json:"min_idle,omitempty"`
	StableWindow    string       `json:"stable_window,omitempty"`
	LockTTL         string       `json:"lock_ttl,omitempty"`
	OrphanAfter     string       `json:"orphan_after,omitempty"`
	MaxAttempts     int          `json:"max_attempts"`
	Filesystems     []Filesystem `json:"filesystems"`
	Policy          PolicyView   `json:"policy"`
	Archive         ArchiveView  `json:"archive"`
	Backup          BackupView   `json:"backup"`
	Gateway         RateView     `json:"gateway"`
	Global          RateView     `json:"global"`
	NATS            NATSView     `json:"nats"`
	Dashboard       DashView     `json:"dashboard"`
}

// Filesystem is one CephFS with the pool names this process will use.
// WarmDisabled means policy will not demote onto a warm pool.
type Filesystem struct {
	Path         string `json:"path"`
	HotPool      string `json:"hot_pool"`
	WarmPool     string `json:"warm_pool,omitempty"`
	WarmDisabled bool   `json:"warm_disabled"`
	TempDir      string `json:"temp_dir"`
	HoldDir      string `json:"hold_dir"`
}

// PolicyView is the disk and tape selection the agent is running.
type PolicyView struct {
	WholeMount       bool     `json:"whole_mount"`
	Prefixes         []string `json:"prefixes"`
	HotExtensions    []string `json:"hot_extensions"`
	ColdExtensions   []string `json:"cold_extensions"`
	RealtimeMinBytes int64    `json:"realtime_min_bytes"`
	FullnessPercent  float64  `json:"fullness_percent"`
	FullnessMinBytes int64    `json:"fullness_min_bytes"`
	OfflineEnabled   bool     `json:"offline_enabled"`
	OfflineInterval  string   `json:"offline_interval,omitempty"`
	OfflineMinBytes  int64    `json:"offline_min_bytes"`
	OfflineAccessAge string   `json:"offline_access_age,omitempty"`
	OfflineModifyAge string   `json:"offline_modify_age,omitempty"`
	OfflineHotExt    []string `json:"offline_hot_extensions"`
	OfflineColdExt   []string `json:"offline_cold_extensions"`
	Reconcile        bool     `json:"reconcile"`
	ArchiveEnabled   bool     `json:"archive_enabled"`
	ArchiveMinBytes  int64    `json:"archive_min_bytes"`
	ArchiveAccessAge string   `json:"archive_access_age,omitempty"`
	ArchiveModifyAge string   `json:"archive_modify_age,omitempty"`
	ArchivePrefixes  []string `json:"archive_prefixes"`
	ArchiveNames     []string `json:"archive_names"`
}

// ArchiveView is the tape endpoint. TokenSet reports that a bearer is
// configured. The bearer itself is not included.
type ArchiveView struct {
	Endpoint    string `json:"endpoint,omitempty"`
	Prefix      string `json:"prefix,omitempty"`
	UID         int    `json:"uid"`
	GID         int    `json:"gid"`
	MaxTasks    int    `json:"max_tasks"`
	GlobalTasks int    `json:"global_tasks"`
	Bin         string `json:"bin,omitempty"`
	Checksum    string `json:"checksum,omitempty"`
	TokenSet    bool   `json:"token_set"`
}

// BackupView is the hpack schedule. The page shows it even when it is off.
type BackupView struct {
	Enabled    bool    `json:"enabled"`
	Level      int     `json:"level"`
	Interval   string  `json:"interval,omitempty"`
	Keep       int     `json:"keep"`
	FullRatio  float64 `json:"full_ratio"`
	MaxTasks   int     `json:"max_tasks"`
	Bin        string  `json:"bin,omitempty"`
	MergeBin   string  `json:"merge_bin,omitempty"`
	ArchiveDir string  `json:"archive_dir,omitempty"`
	ZipPrefix  string  `json:"zip_prefix,omitempty"`
	MinSize    int64   `json:"min_size"`
	VolumeSize string  `json:"volume_size,omitempty"`
	TokenSet   bool    `json:"token_set"`
}

// RateView is a byte and file cap. Zero means unlimited.
type RateView struct {
	MaxTasks       int   `json:"max_tasks,omitempty"`
	MaxBytesPerSec int64 `json:"max_bytes_per_sec"`
	MaxFilesPerSec int64 `json:"max_files_per_sec"`
}

// NATSView is the shared store this gateway joined. The password is omitted.
type NATSView struct {
	Listen           string   `json:"listen"`
	Port             int      `json:"port"`
	User             string   `json:"user,omitempty"`
	ClusterName      string   `json:"cluster_name,omitempty"`
	ClusterAdvertise string   `json:"cluster_advertise,omitempty"`
	StoreDir         string   `json:"store_dir,omitempty"`
	Peers            []string `json:"peers"`
	TLS              bool     `json:"tls"`
}

// DashView is this page's listener. The password and the key path are omitted.
type DashView struct {
	Listen string `json:"listen"`
	User   string `json:"user"`
	Cert   string `json:"cert,omitempty"`
}

// Describe resolves pool names and drops secret values.
func Describe(cfg config.Config) ConfigView {
	prefs, err := policy.Prefixes(cfg.Policy.Prefixes)
	if err != nil {
		prefs = cfg.Policy.Prefixes
	}
	view := ConfigView{
		Version:         version.String(),
		NodeID:          cfg.NodeID,
		Mount:           cfg.Mount,
		Probe:           cfg.Probe,
		ProbeObject:     cfg.ProbeObject,
		IncludeRewrites: cfg.IncludeRewrites,
		MinSize:         cfg.MinSize,
		MinIdle:         prettyDuration(cfg.MinIdle.D()),
		StableWindow:    prettyDuration(cfg.StableWindow.D()),
		LockTTL:         prettyDuration(cfg.LockTTL.D()),
		OrphanAfter:     prettyDuration(cfg.OrphanAfter.D()),
		MaxAttempts:     cfg.MaxAttempts,
		Filesystems:     filesystems(cfg),
		Policy: PolicyView{
			WholeMount:       err == nil && len(prefs) == 0,
			Prefixes:         nonNil(prefs),
			HotExtensions:    nonNil(cfg.Policy.HotExtensions),
			ColdExtensions:   nonNil(cfg.Policy.ColdExtensions),
			RealtimeMinBytes: cfg.Policy.Realtime.MinBytes,
			FullnessPercent:  cfg.Policy.Fullness.Percent,
			FullnessMinBytes: cfg.Policy.Fullness.MinBytes,
			OfflineEnabled:   cfg.Policy.Offline.Enabled,
			OfflineInterval:  prettyDuration(cfg.Policy.Offline.Interval.D()),
			OfflineMinBytes:  cfg.Policy.Offline.MinBytes,
			OfflineAccessAge: prettyDuration(cfg.Policy.Offline.AccessAge.D()),
			OfflineModifyAge: prettyDuration(cfg.Policy.Offline.ModifyAge.D()),
			OfflineHotExt:    nonNil(cfg.Policy.Offline.HotExtensions),
			OfflineColdExt:   nonNil(cfg.Policy.Offline.ColdExtensions),
			Reconcile:        cfg.Policy.Offline.Reconcile,
			ArchiveEnabled:   cfg.Policy.Archive.Enabled,
			ArchiveMinBytes:  cfg.Policy.Archive.MinBytes,
			ArchiveAccessAge: prettyDuration(cfg.Policy.Archive.AccessAge.D()),
			ArchiveModifyAge: prettyDuration(cfg.Policy.Archive.ModifyAge.D()),
			ArchivePrefixes:  nonNil(cfg.Policy.Archive.Prefixes),
			ArchiveNames:     nonNil(cfg.Policy.Archive.Names),
		},
		Archive: ArchiveView{
			Endpoint:    cfg.Archive.Endpoint,
			Prefix:      cfg.Archive.Prefix,
			UID:         cfg.Archive.UID,
			GID:         cfg.Archive.GID,
			MaxTasks:    cfg.Archive.MaxTasks,
			GlobalTasks: cfg.Archive.GlobalTasks,
			Bin:         cfg.Archive.Bin,
			Checksum:    cfg.Archive.Checksum,
			TokenSet:    strings.TrimSpace(cfg.Archive.Token) != "",
		},
		Backup: BackupView{
			Enabled:    cfg.Backup.Enabled,
			Level:      cfg.Backup.Level,
			Interval:   prettyDuration(cfg.Backup.Interval.D()),
			Keep:       cfg.Backup.Keep,
			FullRatio:  cfg.Backup.FullRatio,
			MaxTasks:   cfg.Backup.MaxTasks,
			Bin:        cfg.Backup.Bin,
			MergeBin:   cfg.Backup.MergeBin,
			ArchiveDir: cfg.Backup.ArchiveDir,
			ZipPrefix:  cfg.Backup.ZipPrefix,
			MinSize:    cfg.Backup.MinSize,
			VolumeSize: cfg.Backup.VolumeSize,
			TokenSet:   strings.TrimSpace(cfg.Backup.Token) != "",
		},
		Gateway: RateView{
			MaxTasks:       cfg.Gateway.MaxTasks,
			MaxBytesPerSec: cfg.Gateway.MaxBytesPerSec,
			MaxFilesPerSec: cfg.Gateway.MaxFilesPerSec,
		},
		Global: RateView{
			MaxBytesPerSec: cfg.Global.MaxBytesPerSec,
			MaxFilesPerSec: cfg.Global.MaxFilesPerSec,
		},
		NATS: NATSView{
			Listen:           cfg.NATS.Listen,
			Port:             cfg.NATS.Port,
			User:             cfg.NATS.User,
			ClusterName:      cfg.NATS.ClusterName,
			ClusterAdvertise: cfg.NATS.ClusterAdvertise,
			StoreDir:         cfg.NATS.StoreDir,
			Peers:            nonNil(cfg.NATS.Peers),
			TLS:              cfg.NATS.TLSCert != "" && cfg.NATS.TLSKey != "" && cfg.NATS.TLSCA != "",
		},
		Dashboard: DashView{
			Listen: cfg.Dashboard.Listen,
			User:   cfg.Dashboard.User,
			Cert:   cfg.Dashboard.Cert,
		},
	}
	return view
}

func filesystems(cfg config.Config) []Filesystem {
	mounts := cfg.CephMounts()
	out := make([]Filesystem, 0, len(mounts))
	for _, m := range mounts {
		hot, warm := cfg.Pools(m)
		temp, hold := cfg.Scratch(m)
		out = append(out, Filesystem{
			Path:         m,
			HotPool:      hot,
			WarmPool:     warm,
			WarmDisabled: warm == "",
			TempDir:      temp,
			HoldDir:      hold,
		})
	}
	return out
}

func nonNil(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

// prettyDuration shortens a Go duration so 720h0m0s reads as 720h.
// Zero is empty, which the page shows as off. A trailing 0s is removed
// only after a minute unit, so 30s stays 30s.
func prettyDuration(d time.Duration) string {
	if d == 0 {
		return ""
	}
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}
