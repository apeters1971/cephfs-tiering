// Package scan walks a CephFS mount and queues files for the offline policy.
//
// Each directory has a CephFS recursive change time in the ceph.dir.rctime
// xattr ("seconds.nanoseconds"). The walk stores that value after it has
// listed the directory. The next pass skips a directory whose rctime and
// policy stamp are unchanged, and therefore skips every descendant as well.
// A directory whose rctime moves while it is being listed is not recorded,
// so the following pass visits it again.
package scan

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sort"
	"strings"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
)

// RctimeXattr is the CephFS recursive directory change time.
const RctimeXattr = "ceph.dir.rctime"

// Walker is the filesystem surface a scan needs.
type Walker interface {
	Stat(path string) (fsys.Info, error)
	ListDir(path string) ([]string, error)
	Xattr(path, name string) (string, error)
}

type cursor struct {
	Path   string `json:"path"`
	Rctime string `json:"rctime"`
	Stamp  string `json:"stamp"`
}

// Walk visits root. skip returns true for directories that must not be
// entered. admit selects regular files. enqueue receives the ones that match.
func Walk(ctx context.Context, fs Walker, st store.Store, root, stamp string, skip func(string) bool, admit func(string, fsys.Info) bool, enqueue func(string, fsys.Info)) error {
	root = filepath.Clean(root)
	info, err := fs.Stat(root)
	if err != nil {
		return err
	}
	if !info.Mode.IsDir() {
		return errNotDir(root)
	}
	return walk(ctx, fs, st, root, info.Dev, stamp, skip, admit, enqueue)
}

func walk(ctx context.Context, fs Walker, st store.Store, dir string, dev uint64, stamp string, skip func(string) bool, admit func(string, fsys.Info) bool, enqueue func(string, fsys.Info)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if skip != nil && skip(dir) {
		return nil
	}
	before, beforeOK := readRctime(fs, dir)
	if beforeOK && loadCursor(ctx, st, dir, stamp) == before {
		return nil
	}
	names, err := fs.ListDir(dir)
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == "." || name == ".." {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := fs.Stat(path)
		if err != nil {
			continue
		}
		if dev != 0 && info.Dev != dev {
			continue
		}
		if info.Mode.IsDir() {
			if err := walk(ctx, fs, st, path, dev, stamp, skip, admit, enqueue); err != nil {
				return err
			}
			continue
		}
		if !info.Mode.IsRegular() {
			continue
		}
		if admit != nil && !admit(path, info) {
			continue
		}
		if enqueue != nil {
			enqueue(path, info)
		}
	}
	after, afterOK := readRctime(fs, dir)
	if beforeOK && afterOK && before == after {
		return saveCursor(ctx, st, dir, before, stamp)
	}
	return nil
}

func readRctime(fs Walker, dir string) (string, bool) {
	raw, err := fs.Xattr(dir, RctimeXattr)
	if err != nil {
		return "", false
	}
	raw = strings.Trim(raw, "\x00 \n")
	return raw, raw != ""
}

func loadCursor(ctx context.Context, st store.Store, dir, stamp string) string {
	if st == nil {
		return ""
	}
	raw, _, err := st.Get(ctx, record.ScanKey(dir))
	if err != nil {
		return ""
	}
	var c cursor
	if json.Unmarshal(raw, &c) != nil {
		return ""
	}
	if filepath.Clean(c.Path) != filepath.Clean(dir) || c.Stamp != stamp || c.Rctime == "" {
		return ""
	}
	return c.Rctime
}

func saveCursor(ctx context.Context, st store.Store, dir, rctime, stamp string) error {
	if st == nil {
		return nil
	}
	buf, err := json.Marshal(cursor{Path: dir, Rctime: rctime, Stamp: stamp})
	if err != nil {
		return err
	}
	_, err = st.Put(ctx, record.ScanKey(dir), buf)
	return err
}

type notDir string

func errNotDir(path string) error { return notDir(path) }

func (e notDir) Error() string { return string(e) + " is not a directory" }
