//go:build linux

package fsys

import (
	"errors"
	"fmt"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// FS_IMMUTABLE_FL from linux/fs.h. The ioctl numbers come from x/sys and
// already encode the size of a C long for this architecture.
const fsImmutable = 0x10

func absentXattr(err error) bool {
	return err == unix.ENODATA
}

func (OS) SetImmutable(path string, on bool) error {
	f, err := openNoFollow(path, unix.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	flags, err := unix.IoctlGetInt(int(f.Fd()), unix.FS_IOC_GETFLAGS)
	if err != nil {
		if unsupportedFlag(err) {
			return ErrUnsupported
		}
		return fmt.Errorf("get inode flags: %w", err)
	}
	if on {
		flags |= fsImmutable
	} else {
		flags &^= fsImmutable
	}
	// FS_IOC_SETFLAGS takes a pointer to a long. Go's int matches that on Linux.
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(f.Fd()), uintptr(unix.FS_IOC_SETFLAGS), uintptr(unsafe.Pointer(&flags)))
	if errno != 0 {
		if unsupportedFlag(errno) {
			return ErrUnsupported
		}
		return fmt.Errorf("set inode flags: %w", errno)
	}
	return nil
}

func unsupportedFlag(err error) bool {
	return errors.Is(err, unix.ENOTTY) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS)
}

func setFileLayout(path, pool string) error {
	return setxattr(path, "ceph.file.layout.pool", pool)
}

func setDirLayout(dir, pool string) error {
	if err := setxattr(dir, "ceph.dir.layout.pool", pool); err != nil {
		return fmt.Errorf("set cold pool layout on %s: %w", dir, err)
	}
	return nil
}

func setxattr(path, name, value string) error {
	return withFD(path, func(fd int) error {
		return fsetxattr(fd, name, []byte(value))
	})
}

func linkFd(fd int, newpath string) error {
	// AT_EMPTY_PATH links the inode the descriptor refers to, not whatever
	// the path names now. It needs CAP_DAC_READ_SEARCH, which the service
	// has because it runs as root.
	return unix.Linkat(fd, "", unix.AT_FDCWD, newpath, unix.AT_EMPTY_PATH)
}

func setTimes(fd int, atime, mtime time.Time) error {
	ts := []unix.Timespec{
		unix.NsecToTimespec(atime.UnixNano()),
		unix.NsecToTimespec(mtime.UnixNano()),
	}
	// The empty path with AT_EMPTY_PATH names the inode behind fd, so a
	// symlink swapped in after the open is not the file whose times change.
	return unix.UtimesNanoAt(fd, "", ts, unix.AT_EMPTY_PATH)
}
