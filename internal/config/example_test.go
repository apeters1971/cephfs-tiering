package config

import "testing"

func TestExampleConfigLoads(t *testing.T) {
	prev := lookupHostname
	lookupHostname = func() (string, error) { return "cern-nfs-stateless-01.cern.ch", nil }
	t.Cleanup(func() { lookupHostname = prev })
	cfg, err := Load("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mount != "/cern/home" {
		t.Fatalf("mount %s", cfg.Mount)
	}
	if len(cfg.CephMounts()) != 5 || cfg.CephMounts()[0] != "/dhome00" || cfg.CephMounts()[4] != "/dhome04" {
		t.Fatalf("mounts %v", cfg.CephMounts())
	}
	if cfg.NodeID != "cern-nfs-stateless-01" || len(cfg.NATS.Peers) != 8 {
		t.Fatalf("id %s peers %d", cfg.NodeID, len(cfg.NATS.Peers))
	}
	if cfg.Archive.GlobalTasks != 8 {
		t.Fatalf("archive global_tasks %d", cfg.Archive.GlobalTasks)
	}
	if cfg.NATS.ClusterAdvertise != "cern-nfs-stateless-01.cern.ch:6222" {
		t.Fatalf("advertise %s", cfg.NATS.ClusterAdvertise)
	}
}

func TestHostnamePlaceholderUsesTheShortName(t *testing.T) {
	prev := lookupHostname
	lookupHostname = func() (string, error) { return "cern-nfs-stateless-02.cern.ch", nil }
	t.Cleanup(func() { lookupHostname = prev })
	cfg := Config{NodeID: "${hostname}", Mount: "/cern/home", ColdPool: "cold", Mounts: []Mount{{Path: "/dhome00"}}}
	cfg.NATS.ClusterAdvertise = "${hostname}.cern.ch:6222"
	if err := cfg.expandHostname(); err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "cern-nfs-stateless-02" {
		t.Fatalf("id %s", cfg.NodeID)
	}
	if cfg.NATS.ClusterAdvertise != "cern-nfs-stateless-02.cern.ch:6222" {
		t.Fatalf("advertise %s", cfg.NATS.ClusterAdvertise)
	}
}
