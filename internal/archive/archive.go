// Package archive copies a file to an XRootD endpoint and seals the inode
// so CephFS and NFS clients receive EACCES. A later recall writes the bytes
// back and restores the saved owner, mode, and ACL.
package archive

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
)

const (
	// XattrArchive requests a copy to tape. The scan removes it after the seal.
	XattrArchive = "user.cephfs.tier.archive"
	// XattrRecall requests a pull back. Its value is performance, hot,
	// capacity, or warm. The scan removes it after the file is restored.
	XattrRecall = "user.cephfs.tier.recall"
	XattrState  = "user.cephfs.tier.state"
	XattrUID    = "user.cephfs.tier.uid"
	XattrGID    = "user.cephfs.tier.gid"
	XattrMode   = "user.cephfs.tier.mode"
	XattrACL    = "user.cephfs.tier.acl"
	XattrSize   = "user.cephfs.tier.size"
	XattrCopied = "user.cephfs.tier.copied"
	posixACL    = "system.posix_acl_access"
	stateOn     = "archive"
)

// Client moves bytes. PathClient, when implemented, is used instead so the
// transfer can read the CephFS path directly.
type Client interface {
	Upload(ctx context.Context, remote string, r io.Reader) error
	Download(ctx context.Context, remote string) (io.ReadCloser, error)
}

// PathClient uploads and downloads a filesystem path without an extra spool.
type PathClient interface {
	UploadPath(ctx context.Context, remote, path string) error
	DownloadPath(ctx context.Context, remote, path string) error
}

// Rule is the automatic tape policy. Every configured constraint must match.
// An empty rule matches nothing, so only an xattr or the CLI can queue a file.
type Rule struct {
	MinBytes  int64
	AccessAge time.Duration
	ModifyAge time.Duration
	Prefixes  []string
	Names     []string
	Endpoint  string
}

// Match reports whether rel, relative to the mount, should be copied to tape.
func (r Rule) Match(rel string, name string, size int64, access, modify, now time.Time) bool {
	rel = strings.Trim(filepath.ToSlash(rel), "/")
	set := false
	if r.MinBytes > 0 {
		set = true
		if size < r.MinBytes {
			return false
		}
	}
	if r.AccessAge > 0 {
		set = true
		if access.IsZero() || now.Sub(access) < r.AccessAge {
			return false
		}
	}
	if r.ModifyAge > 0 {
		set = true
		if modify.IsZero() || now.Sub(modify) < r.ModifyAge {
			return false
		}
	}
	if len(r.Prefixes) > 0 {
		set = true
		if !hasPrefix(rel, r.Prefixes) {
			return false
		}
	}
	if len(r.Names) > 0 {
		set = true
		if !hasName(name, r.Names) {
			return false
		}
	}
	return set
}

// Stamp changes when the tape rule or endpoint changes, so the walk visits
// directories it had skipped.
func (r Rule) Stamp() string {
	buf, _ := json.Marshal(r)
	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:8])
}

func hasPrefix(rel string, prefixes []string) bool {
	for _, p := range prefixes {
		p = strings.Trim(filepath.ToSlash(p), "/")
		if p == "" {
			continue
		}
		if rel == p || strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

func hasName(name string, names []string) bool {
	base := strings.ToLower(name)
	for _, n := range names {
		n = strings.ToLower(strings.TrimSpace(n))
		if n != "" && strings.HasPrefix(base, n) {
			return true
		}
	}
	return false
}

// TaskShare is this gateway's archive concurrency.
// global 0 uses local as-is. Otherwise the cluster budget is split across
// live gateway ids, then clipped by local.
func TaskShare(self string, live []string, global, local int) int {
	if local < 1 {
		local = 1
	}
	if global <= 0 {
		return local
	}
	ids := append([]string(nil), live...)
	if len(ids) == 0 {
		ids = []string{self}
	}
	sort.Strings(ids)
	base := global / len(ids)
	extra := global % len(ids)
	share := 0
	for i, id := range ids {
		if id != self {
			continue
		}
		share = base
		if i < extra {
			share++
		}
		break
	}
	if share > local {
		return local
	}
	return share
}

// Remote is the XRootD URL for a file under mount.
// root://host:1094 and prefix /tape/fs become root://host:1094//tape/fs/<rel>.
func Remote(endpoint, prefix, mount, path string) (string, error) {
	if !strings.Contains(endpoint, "://") {
		return "", fmt.Errorf("archive endpoint %q is not a URL", endpoint)
	}
	rel, err := filepath.Rel(filepath.Clean(mount), filepath.Clean(path))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%s is outside %s", path, mount)
	}
	rel = filepath.ToSlash(rel)
	prefix = "/" + strings.Trim(filepath.ToSlash(prefix), "/")
	if prefix == "/" {
		prefix = ""
	}
	return strings.TrimRight(endpoint, "/") + "/" + prefix + "/" + rel, nil
}

// OnTape reports the seal marker written after a successful upload.
func OnTape(fs fsys.Ops, path string) bool {
	v, err := fs.Xattr(path, XattrState)
	return err == nil && strings.Trim(v, "\x00 ") == stateOn
}

// RecallTo reads the recall xattr. The boolean is false when it is absent
// or names something other than a disk tier.
func RecallTo(fs fsys.Ops, path string) (string, bool) {
	v, err := fs.Xattr(path, XattrRecall)
	if err != nil {
		return "", false
	}
	switch strings.ToLower(strings.Trim(v, "\x00 ")) {
	case "hot", "performance":
		return "performance", true
	case "warm", "capacity":
		return "capacity", true
	default:
		return "", false
	}
}

// Requested reports whether the archive xattr is present.
func Requested(fs fsys.Ops, path string) bool {
	_, err := fs.Xattr(path, XattrArchive)
	return err == nil
}

// Request is one archive or recall attempt. Rec is the claimed record.
type Request struct {
	FS       fsys.Ops
	Store    store.Store
	Key      string
	Rec      record.File
	Mount    string
	Endpoint string
	Prefix   string
	UID      int
	GID      int
	HotPool  string
	ColdPool string
	Client   Client
	Lease    time.Duration
	NodeID   string
}

// Do uploads and seals, or downloads and restores, then stores the result.
func (r Request) Do(ctx context.Context) error {
	if r.Client == nil {
		return errors.New("archive endpoint is not configured")
	}
	stop := r.keep(ctx)
	defer stop()
	var err error
	switch {
	case r.Rec.ToArchive():
		err = r.seal(ctx)
	case r.Rec.ToRecall():
		err = r.restore(ctx)
	default:
		err = errors.New("record is not an archive migration")
	}
	if err != nil {
		return err
	}
	return r.finish(ctx)
}

func (r Request) seal(ctx context.Context) error {
	info, err := r.FS.Stat(r.Rec.Path)
	if err != nil {
		return err
	}
	remote, err := Remote(r.Endpoint, r.Prefix, r.Mount, r.Rec.Path)
	if err != nil {
		return err
	}
	copied, _ := r.FS.Xattr(r.Rec.Path, XattrCopied)
	if !(copied == "1" && info.Size == 0) {
		if err := r.upload(ctx, remote, r.Rec.Path); err != nil {
			return err
		}
		if err := r.saveIdentity(info); err != nil {
			return err
		}
	}
	if err := r.lockDown(); err != nil {
		return err
	}
	w, err := r.FS.OpenWrite(r.Rec.Path)
	if err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	_ = r.FS.RemoveXattr(r.Rec.Path, XattrArchive)
	return nil
}

func (r Request) saveIdentity(info fsys.Info) error {
	path := r.Rec.Path
	if acl, err := r.FS.XattrBytes(path, posixACL); err == nil && len(acl) > 0 {
		if err := r.FS.SetXattr(path, XattrACL, base64.StdEncoding.EncodeToString(acl)); err != nil {
			return err
		}
	}
	pairs := [][2]string{
		{XattrUID, strconv.Itoa(info.Uid)},
		{XattrGID, strconv.Itoa(info.Gid)},
		{XattrMode, strconv.FormatUint(uint64(info.Mode.Perm()), 8)},
		{XattrSize, strconv.FormatInt(info.Size, 10)},
		{XattrCopied, "1"},
		{XattrState, stateOn},
	}
	for _, p := range pairs {
		if err := r.FS.SetXattr(path, p[0], p[1]); err != nil {
			return err
		}
	}
	return nil
}

func (r Request) lockDown() error {
	path := r.Rec.Path
	_ = r.FS.RemoveXattr(path, posixACL)
	if err := r.FS.Chown(path, r.UID, r.GID); err != nil {
		return err
	}
	return r.FS.Chmod(path, 0)
}

func (r Request) restore(ctx context.Context) error {
	path := r.Rec.Path
	if !OnTape(r.FS, path) {
		return fmt.Errorf("%s is not archived", path)
	}
	remote, err := Remote(r.Endpoint, r.Prefix, r.Mount, path)
	if err != nil {
		return err
	}
	pool := r.ColdPool
	if r.Rec.RecallTo == "performance" {
		if r.HotPool == "" {
			return errors.New("hot_pool is not configured")
		}
		pool = r.HotPool
	}
	w, err := r.FS.OpenWrite(path)
	if err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	if pool != "" {
		if err := r.FS.SetLayoutPool(path, pool); err != nil {
			return err
		}
	}
	if err := r.download(ctx, remote, path); err != nil {
		return err
	}
	if err := r.restoreIdentity(); err != nil {
		return err
	}
	for _, name := range []string{XattrRecall, XattrState, XattrUID, XattrGID, XattrMode, XattrACL, XattrSize, XattrCopied, XattrArchive} {
		_ = r.FS.RemoveXattr(path, name)
	}
	return nil
}

func (r Request) restoreIdentity() error {
	path := r.Rec.Path
	uid, err := r.num(XattrUID)
	if err != nil {
		return fmt.Errorf("saved uid: %w", err)
	}
	gid, err := r.num(XattrGID)
	if err != nil {
		return fmt.Errorf("saved gid: %w", err)
	}
	modeText, err := r.FS.Xattr(path, XattrMode)
	if err != nil {
		return fmt.Errorf("saved mode: %w", err)
	}
	mode, err := strconv.ParseUint(strings.TrimSpace(modeText), 8, 32)
	if err != nil {
		return fmt.Errorf("saved mode: %w", err)
	}
	if aclText, err := r.FS.Xattr(path, XattrACL); err == nil && aclText != "" {
		raw, err := base64.StdEncoding.DecodeString(aclText)
		if err != nil {
			return fmt.Errorf("saved acl: %w", err)
		}
		if err := r.FS.SetXattrBytes(path, posixACL, raw); err != nil {
			return err
		}
	}
	if err := r.FS.Chown(path, uid, gid); err != nil {
		return err
	}
	return r.FS.Chmod(path, os.FileMode(mode))
}

func (r Request) num(name string) (int, error) {
	v, err := r.FS.Xattr(r.Rec.Path, name)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(v))
}

func (r Request) upload(ctx context.Context, remote, path string) error {
	if p, ok := r.Client.(PathClient); ok {
		return p.UploadPath(ctx, remote, path)
	}
	f, err := r.FS.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return r.Client.Upload(ctx, remote, f)
}

func (r Request) download(ctx context.Context, remote, path string) error {
	if p, ok := r.Client.(PathClient); ok {
		return p.DownloadPath(ctx, remote, path)
	}
	body, err := r.Client.Download(ctx, remote)
	if err != nil {
		return err
	}
	defer body.Close()
	w, err := r.FS.OpenWrite(path)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(w, body)
	closeErr := w.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func (r Request) keep(ctx context.Context) func() {
	if r.Store == nil || r.Lease <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		every := r.Lease / 3
		if every < time.Second {
			every = time.Second
		}
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-t.C:
				r.touch(ctx)
			}
		}
	}()
	return func() { close(done) }
}

func (r Request) touch(ctx context.Context) {
	raw, rev, err := r.Store.Get(ctx, r.Key)
	if err != nil {
		return
	}
	cur, err := record.Unmarshal(raw)
	if err != nil || cur.Fence != r.Rec.Fence || cur.Owner != r.NodeID {
		return
	}
	cur.LeaseUntil = time.Now().Add(r.Lease).UnixNano()
	cur.State = record.StateMigrating
	buf, err := cur.Marshal()
	if err != nil {
		return
	}
	_, _ = r.Store.CAS(ctx, r.Key, buf, rev)
}

func (r Request) finish(ctx context.Context) error {
	raw, rev, err := r.Store.Get(ctx, r.Key)
	if err != nil {
		return err
	}
	cur, err := record.Unmarshal(raw)
	if err != nil {
		return err
	}
	if cur.Fence != r.Rec.Fence || cur.Owner != r.NodeID {
		return errors.New("lost archive lease")
	}
	info, err := r.FS.Stat(r.Rec.Path)
	if err != nil {
		return err
	}
	cur.Size = info.Size
	cur.Owner = ""
	cur.Fence = ""
	cur.LeaseUntil = 0
	cur.LastError = ""
	cur.Attempts = 0
	if r.Rec.ToArchive() {
		cur.State = record.StateArchived
		cur.Tier = "archive"
		cur.Target = record.TargetArchive
	} else if r.Rec.RecallTo == "performance" {
		cur.State = record.StatePromoted
		cur.Tier = "hot"
		cur.Target = record.TargetHot
		cur.RecallTo = ""
	} else {
		cur.State = record.StateCold
		cur.Tier = "cold"
		cur.Target = record.TargetCold
		cur.RecallTo = ""
	}
	buf, err := cur.Marshal()
	if err != nil {
		return err
	}
	_, err = r.Store.CAS(ctx, r.Key, buf, rev)
	return err
}
