package fsys

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// OS is the host filesystem. Layout and the immutable flag are OS-specific.
type OS struct{}

func NewOS() *OS { return &OS{} }

func (OS) Stat(path string) (Info, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return Info{}, err
	}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return Info{}, err
	}
	return Info{
		Size:       fi.Size(),
		ModTime:    fi.ModTime(),
		AccessTime: accessTime(st),
		Inode:      uint64(st.Ino),
		Dev:        uint64(st.Dev),
		Mode:       fi.Mode(),
		Uid:        int(st.Uid),
		Gid:        int(st.Gid),
	}, nil
}

func (OS) Open(path string) (io.ReadCloser, error) {
	return os.Open(path)
}

func (o OS) Create(path string) (File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (OS) OpenWrite(path string) (File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (OS) SetLayoutPool(path, pool string) error {
	return setFileLayout(path, pool)
}

func (OS) Link(oldpath, newpath string) error { return os.Link(oldpath, newpath) }

func (OS) Rename(oldpath, newpath string) error { return os.Rename(oldpath, newpath) }

func (OS) Remove(path string) error { return os.Remove(path) }

func (OS) Lock(path string) (func() error, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
			return nil, ErrBusy
		}
		return nil, err
	}
	return func() error {
		_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		return f.Close()
	}, nil
}

func (OS) SyncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (o OS) SameVolume(path, dir string) (bool, error) {
	a, err := o.Stat(path)
	if err != nil {
		return false, err
	}
	b, err := o.Stat(dir)
	if err != nil {
		return false, err
	}
	return a.Dev == b.Dev, nil
}

func (OS) EnsureCold(tempDir, holdDir, pool string) error {
	if err := os.MkdirAll(tempDir, 0o700); err != nil {
		return err
	}
	if err := os.MkdirAll(holdDir, 0o700); err != nil {
		return err
	}
	if pool == "" {
		return errors.New("cold pool is required")
	}
	return setDirLayout(tempDir, pool)
}

func (OS) EnsureNoBackup(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, ".nobackup"), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	return f.Close()
}

func (OS) SetXattr(path, name, val string) error {
	return unix.Setxattr(path, name, []byte(val), 0)
}

func (OS) RemoveXattr(path, name string) error {
	err := unix.Removexattr(path, name)
	if err == nil || absentXattr(err) {
		return nil
	}
	return err
}

func (OS) XattrBytes(path, name string) ([]byte, error) {
	n, err := unix.Getxattr(path, name, nil)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, n)
	n, err = unix.Getxattr(path, name, buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

func (OS) SetXattrBytes(path, name string, val []byte) error {
	return unix.Setxattr(path, name, val, 0)
}

func (OS) Chown(path string, uid, gid int) error {
	return unix.Lchown(path, uid, gid)
}

func (OS) Chmod(path string, mode os.FileMode) error {
	return os.Chmod(path, mode&modeBits)
}

func (OS) Chtimes(path string, atime, mtime time.Time) error {
	return os.Chtimes(path, atime, mtime)
}

func (OS) ListXattr(path string) ([]string, error) {
	n, err := unix.Llistxattr(path, nil)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	buf := make([]byte, n)
	n, err = unix.Llistxattr(path, buf)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, name := range strings.Split(string(buf[:n]), "\x00") {
		if name != "" {
			names = append(names, name)
		}
	}
	return names, nil
}

func (OS) Xattr(path, name string) (string, error) {
	buf := make([]byte, 256)
	n, err := unix.Getxattr(path, name, buf)
	if err == unix.ERANGE {
		n, err = unix.Getxattr(path, name, nil)
		if err != nil {
			return "", err
		}
		buf = make([]byte, n)
		n, err = unix.Getxattr(path, name, buf)
	}
	if err != nil {
		return "", err
	}
	return strings.TrimRight(string(buf[:n]), "\x00"), nil
}

func accessTime(st unix.Stat_t) time.Time {
	return time.Unix(st.Atim.Sec, st.Atim.Nsec)
}

func (OS) Usage(path string) (Usage, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return Usage{}, err
	}
	bsize := uint64(st.Bsize)
	return Usage{Total: uint64(st.Blocks) * bsize, Avail: uint64(st.Bavail) * bsize}, nil
}

func (OS) ListDir(path string) ([]string, error) {
	ents, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(ents))
	for _, e := range ents {
		names = append(names, e.Name())
	}
	return names, nil
}

type osFile struct{ f *os.File }

func (f osFile) Write(p []byte) (int, error) { return f.f.Write(p) }
func (f osFile) Close() error                { return f.f.Close() }
func (f osFile) Sync() error                 { return f.f.Sync() }
func (f osFile) Name() string                { return f.f.Name() }
