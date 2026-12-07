package config

import "testing"

func TestExampleConfigLoads(t *testing.T) {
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
}
