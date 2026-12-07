// Package fsys is the filesystem surface the migrator needs.
// The memory implementation is what tests drive. The OS implementation talks
// to a CephFS mount on a gateway.
package fsys

import (
	"errors"
	"io"
	"os"
	"time"
)

var (
	ErrBusy      = errors.New("file is busy")
	ErrImmutable = errors.New("file is immutable")
	ErrLayout    = errors.New("cold pool layout was not set before write")
	// ErrUnsupported is returned by SetImmutable on a filesystem without the
	// inode flag. CephFS does not implement it (Ceph tracker #10679).
	ErrUnsupported = errors.New("immutable flag is not supported")
)

// Info is the subset of stat the migrator compares across the swap.
// AccessTime is the file's atime. A zero AccessTime means the clock is unknown.
type Info struct {
	Size       int64
	ModTime    time.Time
	AccessTime time.Time
	Inode      uint64
	Dev        uint64
	Mode       os.FileMode
	Uid        int
	Gid        int
}

const modeBits = os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky

// LayoutPoolXattr is the CephFS pool that holds a file's bytes.
const LayoutPoolXattr = "ceph.file.layout.pool"

// Usage is the capacity of the filesystem that holds path.
type Usage struct {
	Total uint64
	Avail uint64
}

// File is a temp file on the cold tier.
type File interface {
	io.WriteCloser
	Sync() error
	Name() string
}

// Ops is the filesystem.
type Ops interface {
	Stat(path string) (Info, error)
	Open(path string) (io.ReadCloser, error)
	Create(path string) (File, error)
	OpenWrite(path string) (File, error)
	SetLayoutPool(path, pool string) error
	Link(oldpath, newpath string) error
	Rename(oldpath, newpath string) error
	Remove(path string) error
	SetImmutable(path string, on bool) error
	Lock(path string) (unlock func() error, err error)
	SyncDir(path string) error
	SameVolume(path, dir string) (bool, error)
	EnsureCold(tempDir, holdDir, pool string) error
	// EnsureNoBackup creates dir and an empty .nobackup file inside it.
	// HPACK skips a directory that contains that marker.
	EnsureNoBackup(dir string) error
	ListDir(path string) ([]string, error)
	// Xattr reads one extended attribute. CephFS directories expose
	// ceph.dir.rctime here. A missing attribute returns an error.
	Xattr(path, name string) (string, error)
	SetXattr(path, name, val string) error
	RemoveXattr(path, name string) error
	// XattrBytes and SetXattrBytes keep a raw value such as a POSIX ACL.
	XattrBytes(path, name string) ([]byte, error)
	SetXattrBytes(path, name string, val []byte) error
	// ListXattr names every extended attribute on path.
	ListXattr(path string) ([]string, error)
	Chown(path string, uid, gid int) error
	// Chmod keeps the permission bits plus setuid, setgid, and sticky.
	Chmod(path string, mode os.FileMode) error
	Chtimes(path string, atime, mtime time.Time) error
	// Usage reports capacity for the filesystem that holds path.
	Usage(path string) (Usage, error)
}
