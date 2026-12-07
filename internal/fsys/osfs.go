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
	return openNoFollow(path, unix.O_RDONLY)
}

func (o OS) Create(path string) (File, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{os.NewFile(uintptr(fd), path)}, nil
}

func (OS) OpenWrite(path string) (File, error) {
	f, err := openNoFollow(path, unix.O_RDWR|unix.O_TRUNC)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (OS) SetLayoutPool(path, pool string) error {
	return setFileLayout(path, pool)
}

func (OS) Link(oldpath, newpath string) error {
	f, err := openNoFollow(oldpath, unix.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	return linkFd(int(f.Fd()), newpath)
}

func (OS) Rename(oldpath, newpath string) error { return os.Rename(oldpath, newpath) }

func (OS) Remove(path string) error { return os.Remove(path) }

func (OS) Lock(path string) (func() error, error) {
	f, err := openNoFollow(path, unix.O_RDONLY)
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
	d, err := openNoFollow(path, unix.O_RDONLY)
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
	return (OS{}).SetXattrBytes(path, name, []byte(val))
}

func (OS) RemoveXattr(path, name string) error {
	return withFD(path, func(fd int) error {
		err := fremovexattr(fd, name)
		if err == nil || absentXattr(err) {
			return nil
		}
		return err
	})
}

func (OS) XattrBytes(path, name string) ([]byte, error) {
	var out []byte
	err := withFD(path, func(fd int) error {
		buf, err := fgetxattr(fd, name)
		out = buf
		return err
	})
	return out, err
}

func (OS) SetXattrBytes(path, name string, val []byte) error {
	return withFD(path, func(fd int) error {
		return fsetxattr(fd, name, val)
	})
}

func (OS) Chown(path string, uid, gid int) error {
	return withFD(path, func(fd int) error {
		return unix.Fchown(fd, uid, gid)
	})
}

func (OS) Chmod(path string, mode os.FileMode) error {
	return withFD(path, func(fd int) error {
		return unix.Fchmod(fd, uint32(mode&modeBits))
	})
}

func (OS) Chtimes(path string, atime, mtime time.Time) error {
	return withFD(path, func(fd int) error {
		return setTimes(fd, atime, mtime)
	})
}

func (OS) ListXattr(path string) ([]string, error) {
	var names []string
	err := withFD(path, func(fd int) error {
		buf, err := flistxattr(fd)
		if err != nil || len(buf) == 0 {
			return err
		}
		for _, name := range strings.Split(string(buf), "\x00") {
			if name != "" {
				names = append(names, name)
			}
		}
		return nil
	})
	return names, err
}

func (OS) Xattr(path, name string) (string, error) {
	buf, err := (OS{}).XattrBytes(path, name)
	if err != nil {
		return "", err
	}
	return strings.TrimRight(string(buf), "\x00"), nil
}

// openNoFollow opens path and fails if the last component is a symlink.
func openNoFollow(path string, flags int) (*os.File, error) {
	fd, err := unix.Open(path, flags|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func withFD(path string, fn func(fd int) error) error {
	f, err := openNoFollow(path, unix.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	return fn(int(f.Fd()))
}

func fsetxattr(fd int, name string, val []byte) error {
	return unix.Fsetxattr(fd, name, val, 0)
}

func fgetxattr(fd int, name string) ([]byte, error) {
	n, err := unix.Fgetxattr(fd, name, nil)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, n)
	n, err = unix.Fgetxattr(fd, name, buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

func fremovexattr(fd int, name string) error {
	return unix.Fremovexattr(fd, name)
}

func flistxattr(fd int) ([]byte, error) {
	n, err := unix.Flistxattr(fd, nil)
	if err != nil || n == 0 {
		return nil, err
	}
	buf := make([]byte, n)
	n, err = unix.Flistxattr(fd, buf)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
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
