// Package config loads the per-gateway YAML file.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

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
}

// Config is one gateway's settings. A zero byte or file rate means unlimited.
// include_rewrites defaults to false, so only files seen being created are queued.
type Config struct {
	NodeID          string        `yaml:"node_id"`
	Mount           string        `yaml:"mount"`
	ColdPool        string        `yaml:"cold_pool"`
	TempDir         string        `yaml:"temp_dir"`
	HoldDir         string        `yaml:"hold_dir"`
	Probe           string        `yaml:"probe"`
	ProbeObject     string        `yaml:"probe_object"`
	IncludeRewrites bool          `yaml:"include_rewrites"`
	MinSize         int64         `yaml:"min_size"`
	MinIdle         Duration      `yaml:"min_idle"`
	StableWindow    Duration      `yaml:"stable_window"`
	LockTTL         Duration      `yaml:"lock_ttl"`
	OrphanAfter     Duration      `yaml:"orphan_after"`
	MaxAttempts     int           `yaml:"max_attempts"`
	Gateway         GatewayConfig `yaml:"gateway"`
	Global          GlobalConfig  `yaml:"global"`
	NATS            NATSConfig    `yaml:"nats"`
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
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c *Config) ApplyDefaults() {
	if c.Probe == "" {
		c.Probe = "auto"
	}
	if c.TempDir == "" && c.Mount != "" {
		c.TempDir = filepath.Join(c.Mount, ".tiering", "tmp")
	}
	if c.HoldDir == "" && c.Mount != "" {
		c.HoldDir = filepath.Join(c.Mount, ".tiering", "hold")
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
	if !under(c.Mount, c.TempDir) || !under(c.Mount, c.HoldDir) {
		return fmt.Errorf("temp_dir and hold_dir must be on the mount")
	}
	switch c.Probe {
	case "auto", "ebpf", "fanotify", "none":
	default:
		return fmt.Errorf("probe %q is not auto, ebpf, fanotify, or none", c.Probe)
	}
	if len(c.NATS.Peers) >= 2 && c.NATS.ClusterAdvertise == "" {
		return fmt.Errorf("cluster_advertise is required when peers are set")
	}
	if c.Gateway.MaxTasks < 1 {
		return fmt.Errorf("gateway.max_tasks must be at least 1")
	}
	return nil
}

// ClientURL is the local NATS client address used by status and enqueue.
func (c Config) ClientURL() string {
	host := c.NATS.Listen
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("nats://%s:%d", host, c.NATS.Port)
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
