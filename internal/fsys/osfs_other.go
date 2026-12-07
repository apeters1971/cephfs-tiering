//go:build !linux

package fsys

import (
	"fmt"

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
