package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/store"
)

const backupRetry = 15 * time.Minute

func (a *Agent) backupLoop(ctx context.Context) {
	// Membership has to exist before a tree can be hashed across the live gateways.
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			a.backupPass(ctx)
		case <-tick.C:
			a.backupPass(ctx)
		}
	}
}

func (a *Agent) backupPass(ctx context.Context) {
	if a.backupPaused(ctx) {
		return
	}
	if !a.backupBusy.CompareAndSwap(false, true) {
		return
	}
	defer a.backupBusy.Store(false)
	if err := backup.MarkNoBackup(a.cfg.Backup.ArchiveDir); err != nil {
		a.log.Error("backup marker", "err", err)
		return
	}
	a.refreshRate(ctx)
	trees, err := backup.Trees(a.fs, a.cfg.Mount, a.cfg.Backup.Level)
	if err != nil {
		a.log.Error("backup list", "err", err)
		return
	}
	slots := a.cfg.Backup.MaxTasks
	if slots < 1 {
		slots = 1
	}
	jobs := make(chan string)
	var wg sync.WaitGroup
	for i := 0; i < slots; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for tree := range jobs {
				if ctx.Err() != nil || a.backupPaused(ctx) {
					continue
				}
				a.backupTree(ctx, tree)
			}
		}()
	}
	for _, tree := range trees {
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return
		case jobs <- tree:
		}
	}
	close(jobs)
	wg.Wait()
}

func (a *Agent) backupTree(ctx context.Context, tree string) {
	rel, err := backup.Rel(a.cfg.Mount, tree)
	if err != nil {
		a.log.Error("backup path", "path", tree, "err", err)
		return
	}
	key := backup.Key(rel)
	st, rev, ok := a.claimTree(ctx, key, tree, rel)
	if !ok {
		return
	}
	run := a.backupRun
	if run == nil {
		run = backup.Command{}
	}
	prefix := backup.TreePrefix(a.cfg.Backup.ArchiveDir, rel)
	req := backup.Request{
		Bin: a.cfg.Backup.Bin, MergeBin: a.cfg.Backup.MergeBin,
		Source: tree, Prefix: prefix,
		Zip: backup.TreeZip(a.cfg.Backup.ZipPrefix, rel), MinSize: a.cfg.Backup.MinSize,
		VolumeSize: volumeSize(a.cfg.Backup.VolumeSize),
		Ratio:      a.cfg.Backup.FullRatio, Now: time.Now(), Token: a.cfg.Backup.Token,
		Remote: backup.Remote(prefix),
	}
	interval := a.cfg.Backup.Interval.D()
	if interval <= 0 {
		interval = 24 * time.Hour
	}
	var mu sync.Mutex
	var status statusLine
	refreshCtx, stopRefresh := context.WithCancel(ctx)
	defer stopRefresh()
	go a.keepBackup(refreshCtx, &mu, key, &st, &rev, &status, rel)
	req.OnProgress = status.set

	for {
		status.set("starting")
		mu.Lock()
		st.Progress = "starting"
		pending := st.PendingMerge
		before := st.Base
		snapshot := st
		mu.Unlock()
		var drop []string
		snapshot, drop, err = backup.Execute(ctx, run, snapshot, req)
		if err != nil {
			msg := backupFailure(err, a.cfg.Backup.Token)
			a.log.Error("backup", "path", rel, "err", msg, "status", status.get())
			if ctx.Err() == nil {
				a.noteBackup("failed", 0)
			}
			stopRefresh()
			mu.Lock()
			kept := st
			st.BusyUntil = 0
			st.Started = 0
			st.Progress = ""
			st.NextRun = time.Now().Add(backupRetry).UnixNano()
			if ctx.Err() == nil {
				st.LastError = msg
				st.FailedAt = time.Now().UnixNano()
			}
			err = a.putTree(ctx, key, st, &rev)
			mu.Unlock()
			a.removeInterrupted(ctx, rel, kept)
			if err != nil {
				a.log.Error("backup state", "path", rel, "err", err)
			}
			return
		}
		mu.Lock()
		st = snapshot
		st.Owner = a.id
		st.Path = tree
		st.LastError = ""
		st.FailedAt = 0
		// The SquashFS image can push an incremental over the merge ratio.
		// Measure it before deciding whether to keep the incremental.
		if !st.PendingMerge && before != "" && st.Incr != "" {
			a.fillImages(ctx, req.Prefix, &st, true)
			drop = append(drop, backup.Place(&st, a.cfg.Backup.Keep, req.Ratio)...)
		}
		if st.PendingMerge && !pending {
			st.BusyUntil = time.Now().Add(2 * time.Minute).UnixNano()
			st.NextRun = 0
			err = a.putTree(ctx, key, st, &rev)
			mu.Unlock()
			if err != nil {
				a.log.Error("backup state", "path", rel, "err", err)
				return
			}
			continue
		}
		stopRefresh()
		if n, err := treeBytes(a.fs, tree); err == nil {
			st.TreeBytes = n
		}
		st.BusyUntil = 0
		st.Started = 0
		st.Progress = ""
		st.NextRun = time.Now().Add(interval).UnixNano()
		a.fillImages(ctx, req.Prefix, &st, true)
		err = a.putTree(ctx, key, st, &rev)
		mu.Unlock()
		if err != nil {
			a.log.Error("backup state", "path", rel, "err", err)
			return
		}
		kept := backup.Names(st)
		for _, name := range drop {
			if unsafeArchive(name) || kept[name] {
				continue
			}
			if strings.HasPrefix(req.Prefix, "root://") || strings.HasPrefix(req.Zip, "root://") {
				a.removeRootArchive(ctx, rel, name)
			}
			if backup.Remote(req.Prefix) {
				continue
			}
			if err := os.RemoveAll(filepath.Join(req.Prefix, name)); err != nil {
				a.log.Warn("backup cleanup", "path", rel, "archive", name, "err", err)
			}
		}
		switch {
		case before == "":
			a.noteBackup("full", st.BaseBytes)
		case pending:
			a.noteBackup("merge", st.BaseBytes)
		default:
			a.noteBackup("incremental", backup.IncrementalSize(st))
		}
		a.log.Info("backup", "path", rel, "base", st.Base, "incremental", st.Incr)
		return
	}
}

// backupFailure is the text stored for the dashboard. The authz token is
// removed so a command line echoed by hpack never lands in the shared store.
func backupFailure(err error, token string) string {
	msg := strings.TrimSpace(err.Error())
	if msg == "" {
		msg = "backup failed"
	}
	token = strings.TrimSpace(token)
	if token != "" {
		msg = strings.ReplaceAll(msg, token, "[redacted]")
	}
	return msg
}

func volumeSize(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "10G"
	}
	return s
}

const rbytesXattr = "ceph.dir.rbytes"

func treeBytes(fs fsys.Ops, path string) (int64, error) {
	if fs == nil || path == "" {
		return 0, os.ErrNotExist
	}
	raw, err := fs.Xattr(path, rbytesXattr)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
}

// measureTree records the live Ceph tree size and, for an archive written
// before compressed bytes were stored, reads them from archive.json.
func (a *Agent) measureTree(ctx context.Context, st *backup.State, tree, rel string) bool {
	changed := false
	if n, err := treeBytes(a.fs, tree); err == nil && n != st.TreeBytes {
		st.TreeBytes = n
		changed = true
	}
	prefix := backup.TreePrefix(a.cfg.Backup.ArchiveDir, rel)
	if fillCompressed(prefix, st.Base, &st.BaseCompressed) {
		changed = true
	}
	if fillCompressed(prefix, st.Incr, &st.IncrCompressed) {
		changed = true
	}
	if a.fillFiles(ctx, prefix, st.Base, &st.BaseFiles, &st.BaseSquash, &st.BaseZipFiles) {
		changed = true
	}
	if a.fillFiles(ctx, prefix, st.Incr, &st.IncrFiles, &st.IncrSquash, &st.IncrZipFiles) {
		changed = true
	}
	if a.fillImages(ctx, prefix, st, false) {
		changed = true
	}
	return changed
}

// fillImages records the SquashFS file size. force replaces a size already
// stored, which a fresh archive needs. A later pass fills a zero left by an
// archive written before this field existed.
func (a *Agent) fillImages(ctx context.Context, prefix string, st *backup.State, force bool) bool {
	changed := false
	if n, ok := a.imageSize(ctx, prefix, st.Base, st.BaseImage, force); ok {
		st.BaseImage = n
		changed = true
	}
	if n, ok := a.imageSize(ctx, prefix, st.Incr, st.IncrImage, force); ok {
		st.IncrImage = n
		changed = true
	}
	for i := range st.Incrs {
		if n, ok := a.imageSize(ctx, prefix, st.Incrs[i].Name, st.Incrs[i].Image, force); ok {
			st.Incrs[i].Image = n
			changed = true
		}
	}
	for i := range st.Gens {
		if n, ok := a.imageSize(ctx, prefix, st.Gens[i].Name, st.Gens[i].Image, force); ok {
			st.Gens[i].Image = n
			changed = true
		}
	}
	return changed
}

func (a *Agent) imageSize(ctx context.Context, prefix, name string, current int64, force bool) (int64, bool) {
	if name == "" || (!force && current > 0) {
		return 0, false
	}
	n, ok := a.imageBytes(ctx, prefix, name)
	if !ok || n == current {
		return 0, false
	}
	return n, true
}

func (a *Agent) imageBytes(ctx context.Context, prefix, name string) (int64, bool) {
	if strings.HasPrefix(prefix, "root://") {
		for _, file := range []string{"archive.sqsh", "namespace.sqsh"} {
			st, err := a.xrdfs.Stat(ctx, backup.JoinRoot(backup.JoinRoot(prefix, name), file))
			if err != nil || st.IsDir || st.Size <= 0 {
				continue
			}
			return st.Size, true
		}
		return 0, false
	}
	return backup.LocalImage(prefix, name)
}

func (a *Agent) fillFiles(ctx context.Context, prefix, name string, files, squash, zip *int64) bool {
	if name == "" || *files != 0 || *squash != 0 || *zip != 0 {
		return false
	}
	sz, err := a.accounting(ctx, prefix, name)
	if err != nil {
		return false
	}
	*files, *squash, *zip = backup.StoreCounts(sz)
	return true
}

func (a *Agent) accounting(ctx context.Context, prefix, name string) (backup.Sizes, error) {
	if strings.HasPrefix(prefix, "root://") {
		b, err := a.xrdfs.Cat(ctx, backup.JoinRoot(backup.JoinRoot(prefix, name), "archive.json"))
		if err != nil {
			return backup.Sizes{}, err
		}
		return backup.Accounting(b)
	}
	if backup.Remote(prefix) {
		return backup.Sizes{}, os.ErrNotExist
	}
	return backup.ArchiveSizes(filepath.Join(prefix, name, "archive.json"))
}

func fillCompressed(prefix, name string, dest *int64) bool {
	if name == "" || *dest != 0 || backup.Remote(prefix) {
		return false
	}
	sz, err := backup.ArchiveSizes(filepath.Join(prefix, name, "archive.json"))
	if err != nil {
		return false
	}
	*dest = backupRecorded(sz)
	return true
}

func backupRecorded(sz backup.Sizes) int64 {
	if sz.HasCompressed && sz.Compressed > 0 {
		return sz.Compressed
	}
	return -1
}

func (a *Agent) removeInterrupted(ctx context.Context, rel string, st backup.State) {
	prefix := backup.TreePrefix(a.cfg.Backup.ArchiveDir, rel)
	if strings.HasPrefix(prefix, "root://") || strings.HasPrefix(backup.TreeZip(a.cfg.Backup.ZipPrefix, rel), "root://") {
		a.removeRootLeftovers(ctx, rel, st)
	}
	if backup.Remote(prefix) {
		return
	}
	names, err := backup.Interrupted(prefix, backup.Names(st))
	if err != nil {
		a.log.Warn("backup cleanup", "path", rel, "err", err)
		return
	}
	for _, name := range names {
		if unsafeArchive(name) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(prefix, name)); err != nil {
			a.log.Warn("backup cleanup", "path", rel, "archive", name, "err", err)
			continue
		}
		a.log.Info("backup cleanup", "path", rel, "archive", name)
	}
}

// removeRootLeftovers deletes unfinished archive directories on a root://
// SquashFS prefix and the matching ZIP prefix. The recorded full and
// incremental are left in place.
func (a *Agent) removeRootLeftovers(ctx context.Context, rel string, st backup.State) {
	keep := backup.Names(st)
	for _, root := range a.rootArchives(rel) {
		names, err := a.xrdfs.List(ctx, root)
		if err != nil {
			if !a.noteMissingXrdfs(err) {
				a.log.Warn("backup cleanup", "path", rel, "err", err)
			}
			continue
		}
		for _, name := range names {
			if !backup.Leftover(name, keep) {
				continue
			}
			a.removeRootArchive(ctx, rel, name)
		}
	}
}

func (a *Agent) removeRootArchive(ctx context.Context, rel, name string) {
	if unsafeArchive(name) {
		return
	}
	for _, root := range a.rootArchives(rel) {
		target := backup.JoinRoot(root, name)
		removed, err := a.xrdfs.RemoveTree(ctx, target)
		if err != nil {
			if a.noteMissingXrdfs(err) {
				return
			}
			a.log.Warn("backup cleanup", "path", rel, "archive", name, "err", err)
			continue
		}
		if removed {
			a.log.Info("backup cleanup", "path", rel, "archive", name, "url", target)
		}
	}
}

func (a *Agent) rootArchives(rel string) []string {
	var roots []string
	seen := map[string]bool{}
	for _, root := range []string{
		backup.TreePrefix(a.cfg.Backup.ArchiveDir, rel),
		backup.TreeZip(a.cfg.Backup.ZipPrefix, rel),
	} {
		root = strings.TrimRight(strings.TrimSpace(root), "/")
		if !strings.HasPrefix(root, "root://") || seen[root] {
			continue
		}
		seen[root] = true
		roots = append(roots, root)
	}
	return roots
}

func (a *Agent) noteMissingXrdfs(err error) bool {
	if err == nil || !errors.Is(err, exec.ErrNotFound) {
		return false
	}
	a.xrdfsOnce.Do(func() {
		a.log.Warn("backup xrdfs", "err", err)
	})
	return true
}

func (a *Agent) watchZips(ctx context.Context, mu *sync.Mutex, key string, st *backup.State, rev *uint64, status *statusLine, rel string) {
	zip := backup.TreeZip(a.cfg.Backup.ZipPrefix, rel)
	if !strings.HasPrefix(strings.TrimSpace(zip), "root://") {
		return
	}
	if _, err := exec.LookPath(a.xrdfs.Bin); err != nil && a.xrdfs.Bin == "" {
		if _, err2 := exec.LookPath("xrdfs"); err2 != nil {
			a.noteMissingXrdfs(err2)
			return
		}
	}
	every := a.zipEvery
	if every <= 0 {
		every = time.Minute
	}
	a.publishZips(ctx, mu, key, st, rev, status, rel, zip)
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			a.publishZips(ctx, mu, key, st, rev, status, rel, zip)
		}
	}
}

func (a *Agent) publishZips(ctx context.Context, mu *sync.Mutex, key string, st *backup.State, rev *uint64, status *statusLine, rel, zip string) {
	mu.Lock()
	base, incr := st.Base, st.Incr
	mu.Unlock()
	line, err := backup.ZipProgress(ctx, a.xrdfs, zip, base, incr)
	if err != nil {
		if ctx.Err() == nil && !a.noteMissingXrdfs(err) {
			a.log.Warn("backup zip", "path", rel, "err", err)
		}
		return
	}
	if line == "" {
		return
	}
	status.set(line)
	mu.Lock()
	defer mu.Unlock()
	if ctx.Err() != nil || st.Progress == line {
		return
	}
	st.Progress = line
	if err := a.putTree(ctx, key, *st, rev); err != nil && ctx.Err() == nil {
		a.log.Warn("backup progress", "path", rel, "err", err)
		return
	}
	a.log.Info("backup progress", "path", rel, "status", line)
}

func unsafeArchive(name string) bool {
	if name == "" || name == "." || name == ".." {
		return true
	}
	for i := 0; i < len(name); i++ {
		if name[i] == '/' || name[i] == '\\' {
			return true
		}
	}
	return false
}

func (a *Agent) keepBackup(ctx context.Context, mu *sync.Mutex, key string, st *backup.State, rev *uint64, status *statusLine, rel string) {
	go a.watchZips(ctx, mu, key, st, rev, status, rel)
	every := a.backupTick
	if every <= 0 {
		every = 30 * time.Second
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			mu.Lock()
			if ctx.Err() != nil {
				mu.Unlock()
				return
			}
			line := status.get()
			if line != "" && line != "starting" {
				st.Progress = line
			}
			st.BusyUntil = time.Now().Add(2 * time.Minute).UnixNano()
			show := st.Progress
			if show == "" {
				show = "running"
			}
			elapsed := ""
			if st.Started > 0 {
				elapsed = time.Since(time.Unix(0, st.Started)).Round(time.Second).String()
			}
			err := a.putTree(ctx, key, *st, rev)
			path := st.Path
			mu.Unlock()
			a.log.Info("backup progress", "path", path, "status", show, "elapsed", elapsed)
			if err != nil && ctx.Err() == nil {
				a.log.Warn("backup lease", "path", path, "err", err)
			}
		}
	}
}

// statusLine is the latest hpack or hmerge line. The process can replace it
// many times a second; the lease loop publishes it.
type statusLine struct {
	mu sync.Mutex
	s  string
}

func (s *statusLine) set(line string) {
	s.mu.Lock()
	s.s = line
	s.mu.Unlock()
}

func (s *statusLine) get() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.s
}

func (a *Agent) claimTree(ctx context.Context, key, tree, rel string) (backup.State, uint64, bool) {
	raw, rev, err := a.store.Get(ctx, key)
	var st backup.State
	if errors.Is(err, store.ErrNotFound) {
		rev = 0
	} else if err != nil {
		a.log.Error("backup load", "path", rel, "err", err)
		return backup.State{}, 0, false
	} else if err := json.Unmarshal(raw, &st); err != nil {
		a.log.Error("backup load", "path", rel, "err", err)
		return backup.State{}, 0, false
	}
	live := a.liveIDs()
	if len(live) == 0 {
		live = []string{a.id}
	}
	if backup.Assignee(rel, live) != a.id {
		return backup.State{}, 0, false
	}
	now := time.Now()
	if st.BusyUntil > now.UnixNano() {
		return backup.State{}, 0, false
	}
	// The lease has expired, so no gateway is writing this tree. A failed or
	// killed hpack leaves its directory next to the images the record names.
	a.removeInterrupted(ctx, rel, st)
	changed := a.measureTree(ctx, &st, tree, rel)
	if !backup.Due(st, now) {
		if changed {
			if err := a.putTree(ctx, key, st, &rev); err != nil && !errors.Is(err, store.ErrNotFound) {
				a.log.Warn("backup sizes", "path", rel, "err", err)
			}
		}
		return backup.State{}, 0, false
	}
	st.Owner = a.id
	st.Path = tree
	st.Started = now.UnixNano()
	st.Progress = "starting"
	st.BusyUntil = now.Add(2 * time.Minute).UnixNano()
	if err := a.putTreeNew(ctx, key, st, &rev); err != nil {
		return backup.State{}, 0, false
	}
	return st, rev, true
}

func (a *Agent) putTreeNew(ctx context.Context, key string, st backup.State, rev *uint64) error {
	buf, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if *rev == 0 {
		nrev, err := a.store.Create(ctx, key, buf)
		if err != nil {
			return err
		}
		*rev = nrev
		return nil
	}
	return a.putTree(ctx, key, st, rev)
}

func (a *Agent) putTree(ctx context.Context, key string, st backup.State, rev *uint64) error {
	buf, err := json.Marshal(st)
	if err != nil {
		return err
	}
	nrev, err := a.store.CAS(ctx, key, buf, *rev)
	if err != nil {
		return err
	}
	*rev = nrev
	return nil
}
