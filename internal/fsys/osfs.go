package fsys

import (
	"errors"
	"io"
	"os"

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
		Size:    fi.Size(),
		ModTime: fi.ModTime(),
		Inode:   uint64(st.Ino),
		Dev:     uint64(st.Dev),
		Mode:    fi.Mode(),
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
