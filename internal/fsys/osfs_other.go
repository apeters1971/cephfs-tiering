//go:build !linux

package fsys

import (
	"fmt"
	"time"

	"golang.org/x/sys/unix"
)

func absentXattr(err error) bool {
	return err == unix.ENOATTR || err == unix.ENODATA
}

func (OS) SetImmutable(string, bool) error {
	return ErrUnsupported
}

func setFileLayout(string, string) error {
	return fmt.Errorf("ceph layout xattrs are only available on linux")
}

func setDirLayout(string, string) error {
	return fmt.Errorf("ceph layout xattrs are only available on linux")
}

func linkFd(int, string) error {
	return fmt.Errorf("hardlink from a file descriptor is only available on linux")
}

func setTimes(fd int, atime, mtime time.Time) error {
	tv := []unix.Timeval{
		unix.NsecToTimeval(atime.UnixNano()),
		unix.NsecToTimeval(mtime.UnixNano()),
	}
	return unix.Futimes(fd, tv)
}
