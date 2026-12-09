// Package migrate copies a hot-tier file onto the cold tier and publishes it
// with a rename that can be rolled back.
//
// Advisory locks are not enough. knfsd does not take flock for an ordinary
// NFS WRITE, and a lock taken on one gateway does not stop a writer on
// another. CephFS does not implement the immutable inode flag either, so
// the write barrier is the open check: every live gateway's probe is asked
// whether the inode is open, before the copy and again before the rename.
//
// The sequence is:
//
//  1. One gateway owns the file, elected by a compare-and-swap lease in the KV
//     and a CephFS flock so a dead owner's lock disappears with its process.
//  2. Copy into a temp file whose layout pool is the cold pool.
//  3. Hardlink the original aside. That link keeps the inode alive across the
//     rename, which is what makes a rollback possible.
//  4. Set the immutable flag where the filesystem has one, and wait until
//     size and mtime are stable. Recopy if the file moved.
//  5. Give the copy the original's owner, mode, ACL, user xattrs, and times.
//  6. Check again that no gateway has the file open, then rename the temp
//     onto the path. Readers see either the old inode or the complete copy.
//  7. If the hardlink's size or mtime no longer matches the stable snapshot,
//     a write landed in the gap: rename the hardlink back and retry.
//
// A client that still has the pre-rename filehandle cached gets ESTALE and
// looks the name up again. That is a visible error, not a torn file.
package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
)

var (
	ErrBusy      = errors.New("file is busy")
	ErrOpen      = errors.New("file is open on a gateway")
	ErrUnstable  = errors.New("file changed during freeze")
	ErrRaced     = errors.New("write raced the rename; original restored")
	ErrLostFence = errors.New("lost migration lease")
	ErrSkip      = errors.New("file is not a migration candidate")
	ErrRollback  = errors.New("rollback failed")
	// ErrInPlace means the file's layout pool is already the destination.
	// The record has been stored as done. Callers must not release it and
	// must not count the bytes as moved.
	ErrInPlace = errors.New("already on target tier")
)

// Retryable reports errors that should return the file to the hot queue.
func Retryable(err error) bool {
	return errors.Is(err, ErrBusy) ||
		errors.Is(err, ErrOpen) ||
		errors.Is(err, ErrUnstable) ||
		errors.Is(err, ErrRaced) ||
		errors.Is(err, ErrLostFence) ||
		errors.Is(err, context.Canceled)
}

// Pacer limits copy throughput. A nil pacer is unlimited.
type Pacer interface {
	WaitBytes(ctx context.Context, n int) error
}

// Deps are the collaborators for one migration attempt.
type Deps struct {
	FS       fsys.Ops
	Store    store.Store
	Key      string
	Limiter  Pacer
	ColdPool string
	// Pool is the hot pool used when the record asks for a promotion.
	// A demotion uses ColdPool.
	Pool         string
	TempDir      string
	HoldDir      string
	StableWindow time.Duration
	StableTries  int
	LeaseTTL     time.Duration
	MinSize      int64
	NodeID       string
	Sleep        func(time.Duration)
	Now          func() time.Time
	Busy         func(ctx context.Context, dev, ino uint64) bool
}

func (d Deps) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func (d Deps) sleep(ctx context.Context, dur time.Duration) error {
	if dur <= 0 {
		return ctx.Err()
	}
	if d.Sleep != nil {
		d.Sleep(dur)
		return ctx.Err()
	}
	t := time.NewTimer(dur)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Do migrates one claimed file onto the pool selected by rec.Target.
// On success the stored record is cold, or promoted when the target is hot.
// On failure the caller still owns the lease and should release it.
func Do(ctx context.Context, d Deps, rec record.File, _ uint64) (record.File, uint64, error) {
	if rec.Path == "" || !record.ValidFence(rec.Fence) || d.Key == "" {
		return rec, 0, ErrSkip
	}
	src := rec.Path
	unlock, err := d.FS.Lock(src)
	if err != nil {
		if errors.Is(err, fsys.ErrBusy) {
			return rec, 0, ErrBusy
		}
		return rec, 0, err
	}
	defer func() { _ = unlock() }()

	info, err := d.FS.Stat(src)
	if err != nil {
		return rec, 0, err
	}
	if !info.Mode.IsRegular() {
		return rec, 0, ErrSkip
	}
	if !rec.Force && d.MinSize > 0 && info.Size < d.MinSize {
		return rec, 0, ErrSkip
	}
	if rec.Promote() && d.Pool == "" {
		return rec, 0, fmt.Errorf("hot_pool is not configured")
	}
	if !rec.Promote() && d.ColdPool == "" {
		return rec, 0, fmt.Errorf("%w: warm pool is disabled", ErrSkip)
	}
	if rec.Inode != 0 && info.Inode != rec.Inode {
		return rec, 0, ErrSkip
	}
	if d.onPool(src, &rec) {
		saved, rev, err := d.finishInPlace(ctx, rec, info)
		if err != nil {
			return rec, rev, err
		}
		return saved, rev, ErrInPlace
	}
	sameVol, err := d.FS.SameVolume(src, d.TempDir)
	if err != nil {
		return rec, 0, err
	}
	if !sameVol {
		return rec, 0, fmt.Errorf("%w: temp dir is not on the same volume as the file", ErrSkip)
	}
	if d.busy(ctx, info.Dev, info.Inode) {
		return rec, 0, ErrOpen
	}

	temp := filepath.Join(d.TempDir, rec.Fence+".tmp")
	hold := filepath.Join(d.HoldDir, rec.Fence+".hold")
	_ = d.FS.Remove(temp)
	_ = d.FS.Remove(hold)

	published := false
	keepHold := false
	defer func() {
		if published {
			return
		}
		_ = d.FS.SetImmutable(src, false)
		_ = d.FS.Remove(temp)
		if !keepHold {
			_ = d.FS.Remove(hold)
		}
	}()

	lastRenew := d.now()
	before, err := d.FS.Stat(src)
	if err != nil {
		return rec, 0, err
	}
	if err := copyFile(ctx, d, src, temp, true, &rec, &lastRenew); err != nil {
		return rec, 0, err
	}
	afterCopy, err := d.FS.Stat(src)
	if err != nil {
		return rec, 0, err
	}
	if err := d.FS.Link(src, hold); err != nil {
		return rec, 0, fmt.Errorf("hardlink: %w", err)
	}
	flagged := true
	if err := d.FS.SetImmutable(src, true); err != nil {
		if !errors.Is(err, fsys.ErrUnsupported) {
			return rec, 0, fmt.Errorf("immutable: %w", err)
		}
		flagged = false
	}
	frozen, err := waitStable(ctx, d, src)
	if err != nil {
		return rec, 0, err
	}
	if !sameFile(before, frozen) || !sameFile(afterCopy, frozen) {
		if err := copyFile(ctx, d, src, temp, false, &rec, &lastRenew); err != nil {
			return rec, 0, err
		}
		again, err := d.FS.Stat(src)
		if err != nil {
			return rec, 0, err
		}
		if !sameFile(again, frozen) {
			return rec, 0, ErrUnstable
		}
	}
	if err := copyMeta(d.FS, src, temp, frozen, before.AccessTime); err != nil {
		return rec, 0, fmt.Errorf("copy metadata: %w", err)
	}

	own := rec.Fence
	rec.State = record.StateMigrating
	rec.FrozenSize = frozen.Size
	rec.FrozenMTime = frozen.ModTime.UnixNano()
	rec, _, err = d.extend(ctx, rec)
	if err != nil {
		return rec, 0, err
	}
	if d.busy(ctx, frozen.Dev, frozen.Inode) {
		return rec, 0, ErrOpen
	}
	if flagged {
		if err := d.FS.SetImmutable(src, false); err != nil {
			return rec, 0, err
		}
	}
	cur, _, err := d.load(ctx)
	if err != nil {
		return rec, 0, err
	}
	if cur.Fence != own || cur.Owner != d.NodeID || cur.LeaseUntil < d.now().UnixNano() {
		return rec, 0, ErrLostFence
	}
	if !flagged && d.busy(ctx, frozen.Dev, frozen.Inode) {
		return rec, 0, ErrOpen
	}
	cleared, err := d.FS.Stat(src)
	if err != nil {
		return rec, 0, err
	}
	if !sameFile(cleared, frozen) {
		return rec, 0, ErrUnstable
	}
	if err := d.FS.Rename(temp, src); err != nil {
		return rec, 0, err
	}
	holdInfo, holdErr := d.FS.Stat(hold)
	if holdErr != nil || !sameFile(holdInfo, frozen) {
		if rerr := d.FS.Rename(hold, src); rerr != nil {
			keepHold = true
			return rec, 0, fmt.Errorf("%w: %v", ErrRollback, rerr)
		}
		if holdErr != nil {
			return rec, 0, holdErr
		}
		return rec, 0, ErrRaced
	}

	nowInfo, err := d.FS.Stat(src)
	if err != nil {
		keepHold = true
		return rec, 0, err
	}
	rec.State = rec.DoneState()
	if rec.Promote() {
		rec.Tier = "hot"
	} else {
		rec.Tier = "cold"
	}
	rec.Inode = nowInfo.Inode
	rec.Size = nowInfo.Size
	rec.MTime = nowInfo.ModTime.UnixNano()
	rec.Owner = ""
	rec.LeaseUntil = 0
	rec.LastError = ""
	saved, rev, err := d.saveAs(ctx, own, rec)
	if err != nil {
		if rerr := d.FS.Rename(hold, src); rerr != nil {
			keepHold = true
			return rec, rev, fmt.Errorf("%w: %v", ErrRollback, rerr)
		}
		return rec, rev, err
	}
	published = true
	if err := d.FS.Remove(hold); err != nil {
		saved.LastError = "remove hold: " + err.Error()
		saved, rev, _ = d.saveAs(ctx, own, saved)
		return saved, rev, nil
	}
	_ = d.FS.SyncDir(filepath.Dir(src))
	saved.Fence = ""
	saved, rev, err = d.saveAs(ctx, own, saved)
	if err != nil {
		// The file is already cold and the hold is gone. Losing the fence
		// clear only leaves a stale name in the record.
		saved.Fence = own
		return saved, rev, nil
	}
	return saved, rev, nil
}

func (d Deps) busy(ctx context.Context, dev, ino uint64) bool {
	return d.Busy != nil && d.Busy(ctx, dev, ino)
}

func waitStable(ctx context.Context, d Deps, src string) (fsys.Info, error) {
	tries := d.StableTries
	if tries < 1 {
		tries = 1
	}
	var last fsys.Info
	for i := 0; i < tries; i++ {
		a, err := d.FS.Stat(src)
		if err != nil {
			return fsys.Info{}, err
		}
		if err := d.sleep(ctx, d.StableWindow); err != nil {
			return fsys.Info{}, err
		}
		b, err := d.FS.Stat(src)
		if err != nil {
			return fsys.Info{}, err
		}
		if sameFile(a, b) {
			return b, nil
		}
		last = b
	}
	if last.Inode != 0 {
		return fsys.Info{}, ErrUnstable
	}
	return fsys.Info{}, ErrUnstable
}

func copyFile(ctx context.Context, d Deps, src, dst string, fresh bool, rec *record.File, lastRenew *time.Time) error {
	in, err := d.FS.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	var out fsys.File
	if fresh {
		_ = d.FS.Remove(dst)
		out, err = d.FS.Create(dst)
		if err != nil {
			return err
		}
		if err := d.FS.SetLayoutPool(dst, d.destPool(rec)); err != nil {
			_ = out.Close()
			_ = d.FS.Remove(dst)
			return err
		}
	} else {
		out, err = d.FS.OpenWrite(dst)
		if err != nil {
			return err
		}
	}
	defer out.Close()
	buf := make([]byte, 128*1024)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := maybeRenew(ctx, d, rec, lastRenew); err != nil {
			return err
		}
		n, rerr := in.Read(buf)
		if n > 0 {
			if d.Limiter != nil {
				if err := d.Limiter.WaitBytes(ctx, n); err != nil {
					return err
				}
			}
			nw, werr := out.Write(buf[:n])
			if werr != nil {
				return werr
			}
			if nw != n {
				return io.ErrShortWrite
			}
		}
		if rerr == io.EOF {
			return out.Sync()
		}
		if rerr != nil {
			return rerr
		}
	}
}

func maybeRenew(ctx context.Context, d Deps, rec *record.File, last *time.Time) error {
	if d.LeaseTTL <= 0 || d.Store == nil {
		return nil
	}
	if d.now().Sub(*last) < d.LeaseTTL/3 {
		return nil
	}
	updated, _, err := d.extend(ctx, *rec)
	if err != nil {
		return err
	}
	*rec = updated
	*last = d.now()
	return nil
}

func (d Deps) load(ctx context.Context) (record.File, uint64, error) {
	raw, rev, err := d.Store.Get(ctx, d.Key)
	if err != nil {
		return record.File{}, 0, err
	}
	rec, err := record.Unmarshal(raw)
	return rec, rev, err
}

func (d Deps) extend(ctx context.Context, rec record.File) (record.File, uint64, error) {
	var last error
	for attempt := 0; attempt < 3; attempt++ {
		cur, rev, err := d.load(ctx)
		if err != nil {
			return rec, 0, err
		}
		if cur.Fence != rec.Fence || cur.Owner != d.NodeID {
			return cur, rev, ErrLostFence
		}
		cur.LeaseUntil = d.now().Add(d.LeaseTTL).UnixNano()
		if rec.State == record.StateMigrating {
			cur.State = record.StateMigrating
			cur.FrozenSize = rec.FrozenSize
			cur.FrozenMTime = rec.FrozenMTime
		}
		buf, err := cur.Marshal()
		if err != nil {
			return cur, rev, err
		}
		newRev, err := d.Store.CAS(ctx, d.Key, buf, rev)
		if err == nil {
			return cur, newRev, nil
		}
		last = err
		if !errors.Is(err, store.ErrConflict) {
			return cur, rev, err
		}
	}
	if last == nil {
		last = ErrLostFence
	}
	if errors.Is(last, store.ErrConflict) {
		return rec, 0, ErrLostFence
	}
	return rec, 0, last
}

// saveAs writes rec while the stored fence is still own.
func (d Deps) saveAs(ctx context.Context, own string, rec record.File) (record.File, uint64, error) {
	var last error
	for attempt := 0; attempt < 4; attempt++ {
		cur, rev, err := d.load(ctx)
		if err != nil {
			return rec, 0, err
		}
		if cur.Fence != own {
			return cur, rev, ErrLostFence
		}
		buf, err := rec.Marshal()
		if err != nil {
			return rec, rev, err
		}
		newRev, err := d.Store.CAS(ctx, d.Key, buf, rev)
		if err == nil {
			return rec, newRev, nil
		}
		last = err
		if !errors.Is(err, store.ErrConflict) {
			return rec, rev, err
		}
	}
	if errors.Is(last, store.ErrConflict) {
		return rec, 0, ErrLostFence
	}
	return rec, 0, last
}

const posixACL = "system.posix_acl_access"

// copyMeta gives dst the owner, mode, POSIX ACL, user xattrs, and times of
// src. The ceph.* layout of dst is left as the copy set it.
func copyMeta(fs fsys.Ops, src, dst string, info fsys.Info, atime time.Time) error {
	names, err := fs.ListXattr(src)
	if err != nil {
		return err
	}
	if err := fs.Chown(dst, info.Uid, info.Gid); err != nil {
		return err
	}
	for _, name := range names {
		if !strings.HasPrefix(name, "user.") && name != posixACL {
			continue
		}
		val, err := fs.XattrBytes(src, name)
		if err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}
		if err := fs.SetXattrBytes(dst, name, val); err != nil {
			return fmt.Errorf("write %s: %w", name, err)
		}
	}
	if err := fs.Chmod(dst, info.Mode); err != nil {
		return err
	}
	if atime.IsZero() {
		atime = info.AccessTime
	}
	return fs.Chtimes(dst, atime, info.ModTime)
}

func sameFile(a, b fsys.Info) bool {
	return a.Inode == b.Inode && a.Size == b.Size && a.ModTime.UnixNano() == b.ModTime.UnixNano()
}

// Recover finishes or undoes an attempt whose owner died.
// The caller publishes the returned record with a compare-and-swap.
func Recover(fs fsys.Ops, tempDir, holdDir string, rec record.File) (record.File, error) {
	if rec.Path != "" {
		_ = fs.SetImmutable(rec.Path, false)
	}
	if rec.Fence == "" {
		return releaseQueued(rec), nil
	}
	if !record.ValidFence(rec.Fence) {
		rec.LastError = "fence was not a file name"
		return releaseQueued(rec), nil
	}
	temp := filepath.Join(tempDir, rec.Fence+".tmp")
	hold := filepath.Join(holdDir, rec.Fence+".hold")
	info, err := fs.Stat(rec.Path)
	if err != nil {
		_ = fs.Remove(temp)
		_ = fs.Remove(hold)
		rec.State = record.StateError
		rec.LastError = "source missing during recovery"
		rec.Owner = ""
		rec.LeaseUntil = 0
		rec.Fence = ""
		return rec, nil
	}
	swapped := rec.Inode != 0 && info.Inode != rec.Inode
	holdInfo, holdErr := fs.Stat(hold)
	if holdErr == nil {
		if swapped && !snapshotMatch(holdInfo, rec) {
			if rerr := fs.Rename(hold, rec.Path); rerr != nil {
				rec.State = record.StateError
				rec.LastError = "recovery rollback failed: " + rerr.Error()
				rec.Owner = ""
				rec.LeaseUntil = 0
				return rec, nil
			}
			_ = fs.Remove(temp)
			return releaseQueued(rec), nil
		}
		_ = fs.Remove(hold)
		_ = fs.Remove(temp)
		if swapped && snapshotMatch(holdInfo, rec) {
			return releaseDone(rec, info), nil
		}
		return releaseQueued(rec), nil
	}
	_ = fs.Remove(temp)
	if swapped && snapshotMatch(info, rec) {
		return releaseDone(rec, info), nil
	}
	return releaseQueued(rec), nil
}

func snapshotMatch(info fsys.Info, rec record.File) bool {
	if rec.FrozenMTime == 0 && rec.FrozenSize == 0 {
		return false
	}
	return info.Size == rec.FrozenSize && info.ModTime.UnixNano() == rec.FrozenMTime
}

func (d Deps) destPool(rec *record.File) string {
	if rec != nil && rec.Promote() {
		return d.Pool
	}
	return d.ColdPool
}

// onPool reports whether path already stores its bytes on the destination pool.
func (d Deps) onPool(path string, rec *record.File) bool {
	want := d.destPool(rec)
	if want == "" {
		return false
	}
	raw, err := d.FS.Xattr(path, fsys.LayoutPoolXattr)
	if err != nil {
		return false
	}
	return strings.Trim(raw, "\x00 ") == want
}

// finishInPlace records a completed move without copying. The inode stays.
func (d Deps) finishInPlace(ctx context.Context, rec record.File, info fsys.Info) (record.File, uint64, error) {
	own := rec.Fence
	rec.State = rec.DoneState()
	if rec.Promote() {
		rec.Tier = "hot"
	} else {
		rec.Tier = "cold"
	}
	rec.Inode = info.Inode
	rec.Size = info.Size
	rec.MTime = info.ModTime.UnixNano()
	rec.Owner = ""
	rec.LeaseUntil = 0
	rec.LastError = ""
	saved, rev, err := d.saveAs(ctx, own, rec)
	if err != nil {
		return rec, rev, err
	}
	saved.Fence = ""
	saved, rev, err = d.saveAs(ctx, own, saved)
	if err != nil {
		saved.Fence = own
		return saved, rev, nil
	}
	return saved, rev, nil
}

func releaseQueued(rec record.File) record.File {
	rec.State = rec.QueueState()
	if rec.Promote() {
		rec.Tier = "cold"
	} else {
		rec.Tier = "hot"
	}
	rec.Owner = ""
	rec.Fence = ""
	rec.LeaseUntil = 0
	return rec
}

func releaseDone(rec record.File, info fsys.Info) record.File {
	rec.State = rec.DoneState()
	if rec.Promote() {
		rec.Tier = "hot"
	} else {
		rec.Tier = "cold"
	}
	rec.Inode = info.Inode
	rec.Size = info.Size
	rec.MTime = info.ModTime.UnixNano()
	rec.Owner = ""
	rec.Fence = ""
	rec.LeaseUntil = 0
	return rec
}
