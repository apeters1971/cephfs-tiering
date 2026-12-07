//go:build !linux

package fan

import (
	"fmt"

	"cephfs-tiering/internal/probe"
)

func New([]string, bool) (probe.Probe, error) {
	return nil, fmt.Errorf("fanotify probe requires linux")
}
