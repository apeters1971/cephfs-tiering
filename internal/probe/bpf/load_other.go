//go:build !linux

package bpf

import (
	"fmt"

	"cephfs-tiering/internal/probe"
)

func New(string, []string, bool) (probe.Probe, error) {
	return nil, fmt.Errorf("ebpf probe requires linux")
}
