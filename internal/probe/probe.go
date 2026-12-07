// Package probe reports files that were created or written and then closed
// on the local CephFS mount. NFS clients show up here because knfsd enters
// the VFS on this gateway.
package probe

import "context"

type Op uint32

const (
	OpOpen  Op = 1
	OpClose Op = 2
)

// Event is one open or close observed by a probe.
type Event struct {
	Path    string
	Dev     uint64
	Inode   uint64
	Size    int64
	PID     uint32
	Op      Op
	Created bool
	Written bool
}

// Candidate is a file that is closed and worth queueing for migration.
type Candidate struct {
	Path  string
	Dev   uint64
	Inode uint64
	Size  int64
}

// Probe is the local open/close source.
type Probe interface {
	Run(ctx context.Context, out chan<- Candidate) error
	IsOpen(dev, ino uint64) bool
	Degraded() bool
	Close() error
}
