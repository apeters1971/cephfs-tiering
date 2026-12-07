//go:build !linux

package fsys

import "fmt"

func (OS) SetImmutable(string, bool) error {
	return fmt.Errorf("the immutable inode flag is only available on linux")
}

func setFileLayout(string, string) error {
	return fmt.Errorf("ceph layout xattrs are only available on linux")
}

func setDirLayout(string, string) error {
	return fmt.Errorf("ceph layout xattrs are only available on linux")
}
