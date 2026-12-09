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
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/migrate"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
)

const (
	// XattrArchive requests a copy to tape. The file owner sets it.
	// The scan removes it after the seal.
	XattrArchive = "user.cephfs.tier.archive"
	// XattrRecall requests a pull back. Its value is performance, hot,
	// capacity, or warm. The file owner sets it. The scan removes it
	// after the file is restored.
	XattrRecall = "user.cephfs.tier.recall"
	// The names below are in the trusted namespace. Only root can read or
	// write them, so the file owner cannot choose the identity a recall
	// restores or the URL the bytes are fetched from.
	XattrState  = "trusted.cephfs.tier.state"
	XattrUID    = "trusted.cephfs.tier.uid"
	XattrGID    = "trusted.cephfs.tier.gid"
	XattrMode   = "trusted.cephfs.tier.mode"
	XattrACL    = "trusted.cephfs.tier.acl"
	XattrSize   = "trusted.cephfs.tier.size"
	XattrCopied = "trusted.cephfs.tier.copied"
	// XattrMTime and XattrATime keep the times, in Unix nanoseconds, that
	// the truncate and the recall overwrite.
	XattrMTime = "trusted.cephfs.tier.mtime"
	XattrATime = "trusted.cephfs.tier.atime"
	// XattrRemote is the tape URL the bytes went to. A recall reads it
	// rather than recomputing it from the current config.
	XattrRemote = "trusted.cephfs.tier.remote"
	posixACL    = "system.posix_acl_access"
	stateOn     = "archive"
)

// sealXattrs are written by the seal and removed by a recall or a rollback.
var sealXattrs = []string{
	XattrState, XattrUID, XattrGID, XattrMode, XattrACL, XattrSize,
	XattrCopied, XattrMTime, XattrATime, XattrRemote,
}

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
	rel, err := filepath.Rel(filepath.Clean(mount), filepath.Clean(path))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%s is outside %s", path, mount)
	}
	return RemoteName(endpoint, prefix, rel)
}

// RemoteName is the XRootD URL for name below prefix.
func RemoteName(endpoint, prefix, name string) (string, error) {
	if !strings.Contains(endpoint, "://") {
		return "", fmt.Errorf("archive endpoint %q is not a URL", endpoint)
	}
	name = strings.Trim(filepath.ToSlash(filepath.Clean(name)), "/")
	if name == "" || name == "." || name == ".." || strings.HasPrefix(name, "../") {
		return "", fmt.Errorf("archive name %q is not below the prefix", name)
	}
	prefix = "/" + strings.Trim(filepath.ToSlash(prefix), "/")
	if prefix == "/" {
		prefix = ""
	}
	return strings.TrimRight(endpoint, "/") + "/" + prefix + "/" + name, nil
}

// WithAuthz appends the cold-storage token as ?authz=<token>. An empty
// token leaves the URL unchanged. An authz already present is replaced,
// so a recall uses the token from the current config.
func WithAuthz(remote, token string) string {
	if remote == "" || token == "" {
		return remote
	}
	base, query, _ := strings.Cut(remote, "?")
	q, err := url.ParseQuery(query)
	if err != nil {
		q = url.Values{}
	}
	q.Set("authz", token)
	return base + "?" + q.Encode()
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
	FS    fsys.Ops
	Store store.Store
	Key   string
	Rec   record.File
	Mount string
	// Name is the tape name below Prefix. Empty uses the path relative to
	// Mount.
	Name     string
	Endpoint string
	Prefix   string
	UID      int
	GID      int
	HotPool  string
	ColdPool string
	// TempDir is where a recall builds the replacement file. The sealed stub
	// keeps its pool, so the bytes are written to a new file and renamed
	// over it. Empty uses <Mount>/.tiering/tmp.
	TempDir string
	// Token is appended to the tape URL on each transfer. Empty skips it.
	Token  string
	Client Client
	Lease  time.Duration
	NodeID string
	// Busy reports whether any gateway has the inode open.
	Busy func(ctx context.Context, dev, ino uint64) bool
}

func (r Request) remote() (string, error) {
	if r.Name != "" {
		return RemoteName(r.Endpoint, r.Prefix, r.Name)
	}
	return Remote(r.Endpoint, r.Prefix, r.Mount, r.Rec.Path)
}

func (r Request) busy(ctx context.Context, info fsys.Info) bool {
	return r.Busy != nil && r.Busy(ctx, info.Dev, info.Inode)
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
	if errors.Is(err, migrate.ErrInPlace) {
		if ferr := r.finish(ctx); ferr != nil {
			return ferr
		}
	}
	if err != nil {
		return err
	}
	return r.finish(ctx)
}

// seal uploads the file, then takes it away from its owner and truncates
// it. Nothing stops an NFS write, so the file is checked for opens and
// changes before the upload, after it, and once more after the owner has
// lost access. Any change rolls the seal back and leaves the bytes in place.
func (r Request) seal(ctx context.Context) error {
	path := r.Rec.Path
	unlock, err := r.FS.Lock(path)
	if err != nil {
		if errors.Is(err, fsys.ErrBusy) {
			return migrate.ErrBusy
		}
		return err
	}
	defer func() { _ = unlock() }()

	info, err := r.FS.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode.IsRegular() || (r.Rec.Inode != 0 && info.Inode != r.Rec.Inode) {
		return migrate.ErrSkip
	}
	copied, _ := r.FS.Xattr(path, XattrCopied)
	if copied == "1" && r.lockedDown(info) {
		if info.Size == 0 {
			// A crash after the truncate. The tape copy is complete.
			return r.sealed()
		}
		// A crash before the truncate left the file locked down.
		if err := r.unseal(); err != nil {
			return err
		}
		if info, err = r.FS.Stat(path); err != nil {
			return err
		}
	}
	// Drop a previous attempt's attributes. They are trusted only once
	// the inode is owned by the archive account with mode 000.
	r.clearSeal()
	remote, err := r.remote()
	if err != nil {
		return err
	}
	if r.busy(ctx, info) {
		return migrate.ErrOpen
	}
	if err := r.upload(ctx, remote, path); err != nil {
		return err
	}
	if after, err := r.FS.Stat(path); err != nil {
		return err
	} else if !unchanged(info, after) {
		return migrate.ErrUnstable
	}
	var acl []byte
	if raw, err := r.FS.XattrBytes(path, posixACL); err == nil && len(raw) > 0 {
		acl = append([]byte(nil), raw...)
	}
	// Take the file away before writing the identity. trusted.* is already
	// root-only; doing it after the chown means a crash leaves those
	// attributes only on an inode the owner can no longer change.
	if err := r.lockDown(); err != nil {
		return err
	}
	if err := r.saveIdentity(info, remote, acl); err != nil {
		_ = r.putBack(info, acl)
		r.clearSeal()
		return err
	}
	if r.busy(ctx, info) {
		_ = r.unseal()
		return migrate.ErrOpen
	}
	if final, err := r.FS.Stat(path); err != nil || !unchanged(info, final) {
		_ = r.unseal()
		if err != nil {
			return err
		}
		return migrate.ErrUnstable
	}
	w, err := r.FS.OpenWrite(path)
	if err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return r.sealed()
}

func (r Request) sealed() error {
	if err := r.lockDown(); err != nil {
		return err
	}
	if err := r.FS.SetXattr(r.Rec.Path, XattrState, stateOn); err != nil {
		return err
	}
	_ = r.FS.RemoveXattr(r.Rec.Path, XattrArchive)
	return nil
}

// putBack returns a locked-down file to the owner from the stat taken
// before the seal, when the trusted attributes were not written.
func (r Request) putBack(info fsys.Info, acl []byte) error {
	path := r.Rec.Path
	if len(acl) > 0 {
		if err := r.FS.SetXattrBytes(path, posixACL, acl); err != nil {
			return err
		}
	}
	if err := r.FS.Chown(path, info.Uid, info.Gid); err != nil {
		return err
	}
	if err := r.FS.Chmod(path, info.Mode); err != nil {
		return err
	}
	if info.AccessTime.IsZero() || info.ModTime.IsZero() {
		return nil
	}
	return r.FS.Chtimes(path, info.AccessTime, info.ModTime)
}

// underEndpoint reports whether remote is the configured endpoint or a
// path below it. A stored URL that points somewhere else is ignored.
func underEndpoint(endpoint, remote string) bool {
	endpoint = strings.TrimRight(endpoint, "/")
	if endpoint == "" || !strings.Contains(endpoint, "://") || remote == "" {
		return false
	}
	return remote == endpoint || strings.HasPrefix(remote, endpoint+"/")
}

// unseal gives a file that was locked down but not truncated back to its
// owner.
func (r Request) unseal() error {
	if err := r.restoreIdentity(r.Rec.Path); err != nil {
		return fmt.Errorf("unseal: %w", err)
	}
	r.clearSeal()
	return nil
}

func (r Request) clearSeal() {
	for _, name := range sealXattrs {
		_ = r.FS.RemoveXattr(r.Rec.Path, name)
	}
}

// lockedDown reports the owner and mode that only lockDown produces. Only
// then are the saved identity xattrs trusted.
func (r Request) lockedDown(info fsys.Info) bool {
	return info.Uid == r.UID && info.Gid == r.GID && info.Mode.Perm() == 0
}

func unchanged(a, b fsys.Info) bool {
	return a.Inode == b.Inode && a.Size == b.Size && a.ModTime.Equal(b.ModTime)
}

func (r Request) saveIdentity(info fsys.Info, remote string, acl []byte) error {
	path := r.Rec.Path
	if len(acl) > 0 {
		if err := r.FS.SetXattr(path, XattrACL, base64.StdEncoding.EncodeToString(acl)); err != nil {
			return err
		}
	}
	pairs := [][2]string{
		{XattrUID, strconv.Itoa(info.Uid)},
		{XattrGID, strconv.Itoa(info.Gid)},
		{XattrMode, strconv.FormatUint(uint64(unixMode(info.Mode)), 8)},
		{XattrSize, strconv.FormatInt(info.Size, 10)},
		{XattrMTime, strconv.FormatInt(info.ModTime.UnixNano(), 10)},
		{XattrATime, strconv.FormatInt(info.AccessTime.UnixNano(), 10)},
		{XattrRemote, remote},
		{XattrCopied, "1"},
	}
	for _, p := range pairs {
		if err := r.FS.SetXattr(path, p[0], p[1]); err != nil {
			return err
		}
	}
	return nil
}

// unixMode and goMode convert between os.FileMode and the octal st_mode
// permission bits, including setuid 04000, setgid 02000, and sticky 01000.
func unixMode(m os.FileMode) uint32 {
	v := uint32(m.Perm())
	if m&os.ModeSetuid != 0 {
		v |= 0o4000
	}
	if m&os.ModeSetgid != 0 {
		v |= 0o2000
	}
	if m&os.ModeSticky != 0 {
		v |= 0o1000
	}
	return v
}

func goMode(v uint64) os.FileMode {
	m := os.FileMode(v & 0o777)
	if v&0o4000 != 0 {
		m |= os.ModeSetuid
	}
	if v&0o2000 != 0 {
		m |= os.ModeSetgid
	}
	if v&0o1000 != 0 {
		m |= os.ModeSticky
	}
	return m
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
	if r.Rec.RecallTo != "performance" && r.ColdPool == "" {
		return fmt.Errorf("%w: warm pool is disabled", migrate.ErrSkip)
	}
	path := r.Rec.Path
	if !OnTape(r.FS, path) && r.onDestPool(path) {
		return migrate.ErrInPlace
	}
	unlock, err := r.FS.Lock(path)
	if err != nil {
		if errors.Is(err, fsys.ErrBusy) {
			return migrate.ErrBusy
		}
		return err
	}
	defer func() { _ = unlock() }()
	if !OnTape(r.FS, path) {
		return fmt.Errorf("%s is not archived", path)
	}
	info, err := r.FS.Stat(path)
	if err != nil {
		return err
	}
	if !r.lockedDown(info) {
		return fmt.Errorf("%w: %s carries the archive marker but was not sealed by this service", migrate.ErrSkip, path)
	}
	if r.busy(ctx, info) {
		return migrate.ErrOpen
	}
	remote, err := r.FS.Xattr(path, XattrRemote)
	if err != nil || !underEndpoint(r.Endpoint, remote) {
		if remote, err = r.remote(); err != nil {
			return err
		}
	}
	pool := r.ColdPool
	if r.Rec.RecallTo == "performance" {
		if r.HotPool == "" {
			return errors.New("hot_pool is not configured")
		}
		pool = r.HotPool
	}
	// Ceph returns ENOTEMPTY ("directory not empty") when the pool of an
	// existing file is changed. The stub stays where it is. A new empty
	// file takes the target pool, then replaces the stub.
	dir := r.TempDir
	if dir == "" {
		dir = filepath.Join(r.Mount, ".tiering", "tmp")
	}
	hold := filepath.Join(r.Mount, ".tiering", "hold")
	if r.Mount != "" {
		if err := r.FS.EnsureCold(dir, hold, ""); err != nil {
			return err
		}
	}
	name := r.Rec.Fence
	if name == "" {
		name = strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	tmp := filepath.Join(dir, "recall-"+name)
	_ = r.FS.Remove(tmp)
	f, err := r.FS.Create(tmp)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		_ = r.FS.Remove(tmp)
		return err
	}
	if pool != "" {
		if err := r.FS.SetLayoutPool(tmp, pool); err != nil {
			_ = r.FS.Remove(tmp)
			return err
		}
	}
	if err := r.download(ctx, remote, tmp); err != nil {
		_ = r.FS.Remove(tmp)
		return err
	}
	if err := r.restoreIdentity(tmp); err != nil {
		_ = r.FS.Remove(tmp)
		return err
	}
	if err := r.FS.Rename(tmp, path); err != nil {
		_ = r.FS.Remove(tmp)
		return err
	}
	return r.FS.SyncDir(filepath.Dir(path))
}

// onDestPool reports whether a restored file already sits on the pool a
// recall would write. A sealed stub is not checked here.
func (r Request) onDestPool(path string) bool {
	want := r.ColdPool
	if r.Rec.RecallTo == "performance" {
		want = r.HotPool
	}
	if want == "" {
		return false
	}
	raw, err := r.FS.Xattr(path, fsys.LayoutPoolXattr)
	if err != nil {
		return false
	}
	return strings.Trim(raw, "\x00 ") == want
}

func (r Request) restoreIdentity(dst string) error {
	uid, err := r.num(XattrUID)
	if err != nil {
		return fmt.Errorf("saved uid: %w", err)
	}
	gid, err := r.num(XattrGID)
	if err != nil {
		return fmt.Errorf("saved gid: %w", err)
	}
	modeText, err := r.FS.Xattr(r.Rec.Path, XattrMode)
	if err != nil {
		return fmt.Errorf("saved mode: %w", err)
	}
	mode, err := strconv.ParseUint(strings.TrimSpace(modeText), 8, 32)
	if err != nil {
		return fmt.Errorf("saved mode: %w", err)
	}
	if aclText, err := r.FS.Xattr(r.Rec.Path, XattrACL); err == nil && aclText != "" {
		raw, err := base64.StdEncoding.DecodeString(aclText)
		if err != nil {
			return fmt.Errorf("saved acl: %w", err)
		}
		if err := r.FS.SetXattrBytes(dst, posixACL, raw); err != nil {
			return err
		}
	}
	if err := r.FS.Chown(dst, uid, gid); err != nil {
		return err
	}
	if err := r.FS.Chmod(dst, goMode(mode)); err != nil {
		return err
	}
	mtime, merr := r.num64(XattrMTime)
	atime, aerr := r.num64(XattrATime)
	if merr != nil || aerr != nil {
		return nil
	}
	return r.FS.Chtimes(dst, time.Unix(0, atime), time.Unix(0, mtime))
}

func (r Request) num64(name string) (int64, error) {
	v, err := r.FS.Xattr(r.Rec.Path, name)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(v), 10, 64)
}

// CopiedSize is the length saved before an archived inode is truncated.
func CopiedSize(fs fsys.Ops, path string) (int64, bool) {
	v, err := fs.Xattr(path, XattrSize)
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func (r Request) num(name string) (int, error) {
	v, err := r.FS.Xattr(r.Rec.Path, name)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(v))
}

func (r Request) upload(ctx context.Context, remote, path string) error {
	remote = WithAuthz(remote, r.Token)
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
	remote = WithAuthz(remote, r.Token)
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
	if r.Rec.ToArchive() {
		// The inode is now an empty seal. The dashboard counts the bytes
		// that were copied, which were saved before the truncate.
		if n, ok := CopiedSize(r.FS, r.Rec.Path); ok {
			cur.Size = n
		} else if r.Rec.Size > 0 {
			cur.Size = r.Rec.Size
		}
	}
	cur.Recalled = r.Rec.ToRecall()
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
