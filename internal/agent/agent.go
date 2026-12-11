// Package agent claims closed files and migrates them within this gateway's
// share of the cluster rate.
package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"cephfs-tiering/internal/archive"
	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/control"
	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/membership"
	"cephfs-tiering/internal/migrate"
	"cephfs-tiering/internal/policy"
	"cephfs-tiering/internal/probe"
	"cephfs-tiering/internal/rate"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/scan"
	"cephfs-tiering/internal/store"
	"cephfs-tiering/internal/volume"
)

const (
	heartbeatEvery = 2 * time.Second
	memberTTL      = 6 * time.Second
	launchEvery    = 500 * time.Millisecond
)

// Agent is one gateway's migrator.
type Agent struct {
	id    string
	cfg   config.Config
	store store.Store
	fs    fsys.Ops
	probe probe.Probe
	nc    *nats.Conn
	lim   *rate.Limiter
	log   *slog.Logger

	mu      sync.Mutex
	pending []string
	queued  map[string]bool
	live    []string

	active        atomic.Int32
	archiveActive atomic.Int32
	backupRun     backup.Runner
	backupBusy    atomic.Bool
	// backupTick is how often a running backup publishes its status.
	// Zero means 30 seconds.
	backupTick time.Duration
	// zipEvery is how often a root:// ZIP prefix is listed. Zero means 1 minute.
	zipEvery  time.Duration
	xrdfs     backup.Xrdfs
	xrdfsOnce sync.Once
	activity  Activity
	tape      archive.Client
	wg        sync.WaitGroup
	lastBps   int64
	lastFps   int64

	table []volume.Entry
	devs  map[int]uint64
	usage map[string]usageSample

	ctrl   control.State
	ctrlAt time.Time
}

const openSubject = "cephfs.tiering.isopen."

type usageSample struct {
	at   time.Time
	full bool
}

func New(cfg config.Config, st store.Store, fs fsys.Ops, p probe.Probe, nc *nats.Conn, log *slog.Logger) *Agent {
	if log == nil {
		log = slog.Default()
	}
	ag := &Agent{
		id:     cfg.NodeID,
		cfg:    cfg,
		store:  st,
		fs:     fs,
		probe:  p,
		nc:     nc,
		lim:    rate.NewLimiter(0, 0),
		log:    log,
		queued: make(map[string]bool),
	}
	if cfg.Archive.Endpoint != "" {
		ag.tape = archive.Xrdcp{Bin: cfg.Archive.Bin, Checksum: cfg.Archive.Checksum}
	}
	if cfg.Backup.Enabled {
		ag.backupRun = backup.Command{}
	}
	return ag
}

// Activity receives migrations and backups finished on this gateway.
type Activity interface {
	NoteTier(ok bool, bytes int64, recall bool)
	NoteBackup(kind string, bytes int64)
}

// SetActivity attaches the dashboard timeline. A nil sink discards events.
func (a *Agent) SetActivity(act Activity) {
	a.activity = act
}

func (a *Agent) noteTier(ok bool, n int64, recall bool) {
	if a.activity != nil {
		a.activity.NoteTier(ok, n, recall)
	}
}

func (a *Agent) noteBackup(kind string, n int64) {
	if a.activity != nil {
		a.activity.NoteBackup(kind, n)
	}
}

// Run heartbeats, consumes probe candidates, and migrates until ctx is cancelled.
func (a *Agent) Run(ctx context.Context) error {
	if err := a.reloadTable(); err != nil && len(a.cfg.Mounts) > 0 {
		return err
	}
	for _, m := range a.cfg.CephMounts() {
		if err := a.fs.EnsureNoBackup(filepath.Join(m, ".tiering")); err != nil {
			return err
		}
		temp, hold := a.cfg.Scratch(m)
		hot, warm := a.cfg.Pools(m)
		pool := warm
		if pool == "" {
			pool = hot
		}
		if err := a.fs.EnsureCold(temp, hold, pool); err != nil {
			return err
		}
		if warm == "" {
			a.log.Warn("warm pool disabled", "mount", m, "hot_pool", hot)
		}
	}
	if a.nc != nil {
		sub, err := a.nc.Subscribe(openSubject+a.id, a.onOpenQuery)
		if err != nil {
			return err
		}
		defer sub.Unsubscribe()
	}
	if a.probe != nil {
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			a.consume(ctx)
		}()
	}
	if a.cfg.Policy.Offline.Enabled || a.cfg.Policy.Archive.Enabled {
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			a.offlineLoop(ctx)
		}()
	}
	if a.cfg.Backup.Enabled {
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			a.backupLoop(ctx)
		}()
	}
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		a.heartbeats(ctx)
	}()
	tick := time.NewTicker(launchEvery)
	defer tick.Stop()
	n := 0
	for {
		select {
		case <-ctx.Done():
			a.wg.Wait()
			return nil
		case <-tick.C:
			n++
			if n%10 == 1 {
				a.sweep(ctx)
			}
			a.launch(ctx)
		}
	}
}

func (a *Agent) consume(ctx context.Context) {
	ch := make(chan probe.Candidate, 256)
	go func() {
		err := a.probe.Run(ctx, ch)
		if err != nil && ctx.Err() == nil {
			a.log.Error("probe stopped", "err", err)
		}
		close(ch)
	}()
	for c := range ch {
		a.observe(ctx, c)
	}
}

func (a *Agent) observe(ctx context.Context, c probe.Candidate) {
	if a.tierPaused(ctx) {
		return
	}
	path, vol, ok := a.onVolume(c.Path)
	if !ok {
		return
	}
	c.Path = path
	set := a.cfg.RealtimeSet(a.diskFull(ctx, vol))
	if !set.Match(policy.Meta{Name: filepath.Base(c.Path), Path: a.relPath(c.Path), Size: c.Size}, time.Now()) {
		return
	}
	if _, warm := a.cfg.Pools(vol); warm == "" {
		return
	}
	if idx, ok := a.volIndex(c.Path); ok {
		a.queue(ctx, idx, c)
	}
}

func (a *Agent) queue(ctx context.Context, vol int, c probe.Candidate) {
	key := record.FileKey(vol, c.Inode)
	now := time.Now().UnixNano()
	rec := record.File{
		Path: c.Path, Vol: vol, Dev: c.Dev, Inode: c.Inode, Size: c.Size,
		State: record.StateHot, Tier: "hot", Seen: now,
	}
	buf, err := rec.Marshal()
	if err != nil {
		return
	}
	if _, err := a.store.Create(ctx, key, buf); err == nil {
		a.enqueue(key)
		return
	} else if !errors.Is(err, store.ErrConflict) {
		a.log.Warn("queue file", "path", c.Path, "err", err)
		return
	}
	raw, rev, err := a.store.Get(ctx, key)
	if err != nil {
		return
	}
	cur, err := record.Unmarshal(raw)
	if err != nil {
		return
	}
	switch cur.State {
	case record.StateHot, record.StateError, record.StateSkipped:
	default:
		return
	}
	cur.Path = c.Path
	cur.Vol = vol
	cur.Dev = c.Dev
	cur.Size = c.Size
	cur.Seen = now
	cur.State = record.StateHot
	cur.Tier = "hot"
	cur.Recalled = false
	cur.LastError = ""
	buf, err = cur.Marshal()
	if err != nil {
		return
	}
	if _, err := a.store.CAS(ctx, key, buf, rev); err == nil {
		a.enqueue(key)
	}
}

func (a *Agent) launch(ctx context.Context) {
	if a.probe != nil && a.probe.Degraded() {
		return
	}
	paused := a.tierPaused(ctx)
	a.refreshRate(ctx)
	room := a.cfg.Gateway.MaxTasks - int(a.active.Load())
	archiveRoom := a.archiveLimit() - int(a.archiveActive.Load())
	if room <= 0 && archiveRoom <= 0 {
		return
	}
	keys := a.takePending((room + archiveRoom + 1) * 4)
	for _, key := range keys {
		if paused && a.holdForResume(ctx, key) {
			a.enqueue(key)
			continue
		}
		kind := a.jobKind(ctx, key)
		if kind == "" {
			continue
		}
		if kind == "archive" {
			if int(a.archiveActive.Load()) >= a.archiveLimit() {
				a.enqueue(key)
				continue
			}
		} else if int(a.active.Load()) >= a.cfg.Gateway.MaxTasks {
			a.enqueue(key)
			continue
		}
		rec, rev, ok := a.claim(ctx, key)
		if !ok {
			continue
		}
		a.wg.Add(1)
		if rec.OnTape() {
			a.archiveActive.Add(1)
			go func(key string, rec record.File, rev uint64) {
				defer a.wg.Done()
				defer a.archiveActive.Add(-1)
				a.runClaimed(ctx, key, rec, rev)
			}(key, rec, rev)
			continue
		}
		a.active.Add(1)
		go func(key string, rec record.File, rev uint64) {
			defer a.wg.Done()
			defer a.active.Add(-1)
			a.runClaimed(ctx, key, rec, rev)
		}(key, rec, rev)
	}
}

func (a *Agent) archiveLimit() int {
	return archive.TaskShare(a.id, a.liveIDs(), a.cfg.Archive.GlobalTasks, a.cfg.Archive.MaxTasks)
}

func (a *Agent) jobKind(ctx context.Context, key string) string {
	raw, _, err := a.store.Get(ctx, key)
	if err != nil {
		return ""
	}
	rec, err := record.Unmarshal(raw)
	if err != nil || !claimable(rec, time.Now()) {
		return ""
	}
	if rec.OnTape() {
		return "archive"
	}
	return "pool"
}

func (a *Agent) runClaimed(ctx context.Context, key string, rec record.File, _ uint64) {
	stop := a.holdLease(ctx, key, rec)
	err := a.lim.WaitFile(ctx)
	stop()
	if err != nil {
		a.release(ctx, key, rec, err)
		return
	}
	placed, err := a.place(rec.Path)
	if err != nil {
		a.release(ctx, key, rec, err)
		return
	}
	rec.Path = placed
	if idx, ok := a.volIndex(placed); ok {
		rec.Vol = idx
	}
	root, ok := a.volumeOf(rec.Path)
	if !ok {
		root = a.cfg.CephMounts()[0]
	}
	hot, warm := a.cfg.Pools(root)
	if rec.OnTape() {
		if rec.ToRecall() && rec.RecallTo != "performance" && warm == "" {
			err := fmt.Errorf("%w: warm pool is disabled", migrate.ErrSkip)
			a.log.Warn("archive", "path", rec.Path, "err", err)
			a.release(ctx, key, rec, err)
			return
		}
		vol := rec.Vol
		temp, _ := a.cfg.Scratch(root)
		err := archive.Request{
			FS: a.fs, Store: a.store, Key: key, Rec: rec,
			Mount: root, Name: a.tapeName(root, rec.Path),
			Endpoint: a.cfg.Archive.Endpoint, Prefix: a.cfg.Archive.Prefix,
			Token: a.cfg.Archive.Token,
			UID:   a.cfg.Archive.UID, GID: a.cfg.Archive.GID,
			HotPool: hot, ColdPool: warm,
			TempDir: temp,
			Client:  a.tape, Lease: a.cfg.LockTTL.D(), NodeID: a.id,
			Busy: func(ctx context.Context, dev, ino uint64) bool {
				return a.fileBusy(ctx, vol, dev, ino)
			},
		}.Do(ctx)
		if errors.Is(err, migrate.ErrInPlace) {
			a.log.Info("already on tier", "path", rec.Path, "target", rec.Target, "recall", rec.RecallTo)
			return
		}
		if err != nil {
			a.log.Warn("archive", "path", rec.Path, "err", err)
			a.release(ctx, key, rec, err)
			return
		}
		a.log.Info("archived", "path", rec.Path, "target", rec.Target, "recall", rec.RecallTo)
		a.noteTier(true, rec.Size, rec.ToRecall())
		return
	}
	if rec.Promote() && hot == "" {
		err := fmt.Errorf("hot_pool is not configured")
		a.log.Warn("migrate", "path", rec.Path, "err", err)
		a.release(ctx, key, rec, err)
		return
	}
	if !rec.Promote() && warm == "" {
		err := fmt.Errorf("%w: warm pool is disabled", migrate.ErrSkip)
		a.log.Warn("migrate", "path", rec.Path, "err", err)
		a.release(ctx, key, rec, err)
		return
	}
	out, _, err := migrate.Do(ctx, a.deps(key, rec), rec, 0)
	if errors.Is(err, migrate.ErrInPlace) {
		a.log.Info("already on tier", "path", rec.Path, "target", rec.Target)
		return
	}
	if err != nil {
		a.log.Warn("migrate", "path", rec.Path, "err", err)
		a.release(ctx, key, rec, err)
		return
	}
	a.log.Info("migrated", "path", rec.Path, "bytes", out.Size, "inode", out.Inode)
	a.noteTier(true, out.Size, false)
}

func (a *Agent) deps(key string, rec record.File) migrate.Deps {
	min := a.cfg.MinSize
	if rec.Force {
		min = 0
	}
	vol, ok := a.volumeOf(rec.Path)
	if !ok {
		vol = a.cfg.CephMounts()[0]
	}
	hot, warm := a.cfg.Pools(vol)
	pool := ""
	if rec.Promote() {
		pool = hot
	}
	temp, hold := a.cfg.Scratch(vol)
	idx := rec.Vol
	return migrate.Deps{
		FS: a.fs, Store: a.store, Key: key, Limiter: a.lim,
		ColdPool: warm, Pool: pool, TempDir: temp, HoldDir: hold,
		StableWindow: a.cfg.StableWindow.D(), StableTries: 3,
		LeaseTTL: a.cfg.LockTTL.D(), MinSize: min, NodeID: a.id,
		Busy: func(ctx context.Context, dev, ino uint64) bool {
			return a.fileBusy(ctx, idx, dev, ino)
		},
	}
}

// fileBusy asks the local probe with this gateway's device number and the
// peers with the volume index, which they map to their own device number.
func (a *Agent) fileBusy(ctx context.Context, vol int, dev, ino uint64) bool {
	if a.probe != nil && (a.probe.Degraded() || a.probe.IsOpen(dev, ino)) {
		return true
	}
	return a.peersBusy(ctx, vol, ino)
}

// tapeName is the file's name below archive.prefix: the path relative to
// its CephFS mount. With several mounts the mount's base name comes first,
// so equal relative paths on different filesystems stay apart.
func (a *Agent) tapeName(root, path string) string {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return ""
	}
	if len(a.cfg.Mounts) == 0 {
		return rel
	}
	return filepath.Join(filepath.Base(root), rel)
}

// holdLease keeps extending the claim until the returned func is called.
// The rate limiter can hold a claimed file longer than the lease.
func (a *Agent) holdLease(ctx context.Context, key string, rec record.File) func() {
	ttl := a.cfg.LockTTL.D()
	if ttl <= 0 {
		return func() {}
	}
	every := ttl / 3
	if every < time.Second {
		every = time.Second
	}
	done := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-t.C:
				a.extendLease(ctx, key, rec, ttl)
			}
		}
	}()
	return func() {
		close(done)
		<-exited
	}
}

func (a *Agent) extendLease(ctx context.Context, key string, rec record.File, ttl time.Duration) {
	raw, rev, err := a.store.Get(ctx, key)
	if err != nil {
		return
	}
	cur, err := record.Unmarshal(raw)
	if err != nil || cur.Owner != a.id || cur.Fence != rec.Fence {
		return
	}
	cur.LeaseUntil = time.Now().Add(ttl).UnixNano()
	buf, err := cur.Marshal()
	if err != nil {
		return
	}
	_, _ = a.store.CAS(ctx, key, buf, rev)
}

func (a *Agent) release(ctx context.Context, key string, rec record.File, cause error) {
	raw, rev, err := a.store.Get(ctx, key)
	if err != nil {
		a.log.Warn("release", "key", key, "err", err)
		return
	}
	cur, err := record.Unmarshal(raw)
	if err != nil {
		return
	}
	if cur.State == record.StateCold || cur.State == record.StatePromoted || cur.State == record.StateArchived || (cur.Fence != "" && cur.Fence != rec.Fence) {
		return
	}
	now := time.Now()
	failed := false
	requeue := func() {
		cur.State = cur.QueueState()
		switch {
		case cur.ToArchive():
			cur.Tier = "disk"
		case cur.ToRecall():
			cur.Tier = "archive"
		case cur.Promote():
			cur.Tier = "cold"
		default:
			cur.Tier = "hot"
		}
		cur.NotBefore = now.Add(backoff(cur.Attempts, cause)).UnixNano()
		cur.LastError = cause.Error()
	}
	switch {
	case errors.Is(cause, migrate.ErrSkip):
		cur.State = record.StateSkipped
		cur.LastError = cause.Error()
	case migrate.Retryable(cause):
		if errors.Is(cause, migrate.ErrUnstable) || errors.Is(cause, migrate.ErrRaced) {
			cur.Attempts++
		}
		requeue()
	default:
		cur.Attempts++
		cur.LastError = cause.Error()
		if cur.Attempts >= a.cfg.MaxAttempts {
			cur.State = record.StateError
			failed = true
		} else {
			requeue()
		}
	}
	cur.Owner = ""
	cur.Fence = ""
	cur.LeaseUntil = 0
	buf, err := cur.Marshal()
	if err != nil {
		return
	}
	if _, err := a.store.CAS(ctx, key, buf, rev); err != nil {
		a.log.Warn("release cas", "key", key, "err", err)
		return
	}
	if failed {
		a.noteTier(false, cur.Size, cur.ToRecall())
	}
}

func (a *Agent) claim(ctx context.Context, key string) (record.File, uint64, bool) {
	raw, rev, err := a.store.Get(ctx, key)
	if err != nil {
		return record.File{}, 0, false
	}
	rec, err := record.Unmarshal(raw)
	if err != nil {
		return record.File{}, 0, false
	}
	now := time.Now()
	if !claimable(rec, now) {
		return record.File{}, 0, false
	}
	if a.tierPaused(ctx) && !rec.Manual && !rec.ToRecall() {
		return record.File{}, 0, false
	}
	var seen time.Time
	if rec.Seen != 0 {
		seen = time.Unix(0, rec.Seen)
	}
	if !preferred(a.id, a.liveIDs(), rec.Inode, seen, now, a.cfg.OrphanAfter.D()) {
		return record.File{}, 0, false
	}
	if !seen.IsZero() && a.cfg.MinIdle.D() > 0 && now.Sub(seen) < a.cfg.MinIdle.D() {
		return record.File{}, 0, false
	}
	if a.fileBusy(ctx, rec.Vol, a.localDev(rec.Vol, rec.Dev), rec.Inode) {
		return record.File{}, 0, false
	}
	rec.State = record.StateClaimed
	rec.Owner = a.id
	rec.Fence = newFence()
	rec.LeaseUntil = now.Add(a.cfg.LockTTL.D()).UnixNano()
	buf, err := rec.Marshal()
	if err != nil {
		return record.File{}, 0, false
	}
	newRev, err := a.store.CAS(ctx, key, buf, rev)
	if err != nil {
		return record.File{}, 0, false
	}
	return rec, newRev, true
}

func (a *Agent) sweep(ctx context.Context) {
	if len(a.cfg.Mounts) > 0 {
		if err := a.reloadTable(); err != nil {
			a.log.Warn("mount table", "err", err)
		}
	}
	kvs, err := a.store.List(ctx, "file.")
	if err != nil {
		a.log.Warn("list files", "err", err)
		return
	}
	now := time.Now().UnixNano()
	for _, kv := range kvs {
		rec, err := record.Unmarshal(kv.Value)
		if err != nil {
			continue
		}
		switch rec.State {
		case record.StateClaimed, record.StateMigrating:
			if rec.LeaseUntil >= now {
				continue
			}
			if rec.OnTape() {
				rec.State = rec.QueueState()
				rec.Owner = ""
				rec.Fence = ""
				rec.LeaseUntil = 0
				buf, err := rec.Marshal()
				if err != nil {
					continue
				}
				if _, err := a.store.CAS(ctx, kv.Key, buf, kv.Rev); err == nil {
					a.enqueue(kv.Key)
				}
				continue
			}
			placed, err := a.place(rec.Path)
			if err != nil {
				continue
			}
			rec.Path = placed
			vol, _ := a.volumeOf(placed)
			temp, hold := a.cfg.Scratch(vol)
			next, err := migrate.Recover(a.fs, temp, hold, rec)
			if err != nil {
				continue
			}
			buf, err := next.Marshal()
			if err != nil {
				continue
			}
			if _, err := a.store.CAS(ctx, kv.Key, buf, kv.Rev); err == nil &&
				(next.State == record.StateHot || next.State == record.StatePromote) {
				a.enqueue(kv.Key)
			}
		case record.StateCold, record.StatePromoted:
			if rec.Fence == "" {
				continue
			}
			placed, err := a.place(rec.Path)
			if err != nil {
				continue
			}
			rec.Path = placed
			vol, ok := a.volumeOf(placed)
			if !ok {
				continue
			}
			_, hold := a.cfg.Scratch(vol)
			if record.ValidFence(rec.Fence) {
				_ = a.fs.Remove(filepath.Join(hold, rec.Fence+".hold"))
			}
			rec.Fence = ""
			buf, err := rec.Marshal()
			if err != nil {
				continue
			}
			_, _ = a.store.CAS(ctx, kv.Key, buf, kv.Rev)
		case record.StateArchived:
			a.rememberArchiveSize(ctx, kv.Key, kv.Rev, rec)
		case record.StateHot, record.StatePromote, record.StateArchive, record.StateRecall:
			a.enqueue(kv.Key)
		}
	}
}

// rememberArchiveSize writes the copied length back onto a record that was
// stored as 0 after the inode was truncated. The length lives in the seal
// xattr. Once the record carries it, later sweeps leave it alone.
func (a *Agent) rememberArchiveSize(ctx context.Context, key string, rev uint64, rec record.File) {
	if rec.Size > 0 {
		return
	}
	placed, err := a.place(rec.Path)
	if err != nil {
		return
	}
	n, ok := archive.CopiedSize(a.fs, placed)
	if !ok || n <= 0 {
		return
	}
	rec.Size = n
	buf, err := rec.Marshal()
	if err != nil {
		return
	}
	_, _ = a.store.CAS(ctx, key, buf, rev)
}

func (a *Agent) diskFull(ctx context.Context, vol string) bool {
	if a.cfg.Policy.Fullness.Percent <= 0 || vol == "" {
		return false
	}
	a.mu.Lock()
	if s, ok := a.usage[vol]; ok && time.Since(s.at) < 5*time.Second {
		a.mu.Unlock()
		return s.full
	}
	a.mu.Unlock()
	usage, err := a.fs.Usage(vol)
	full := err == nil && policy.Full(usage.Total, usage.Avail, a.cfg.Policy.Fullness.Percent)
	a.mu.Lock()
	if a.usage == nil {
		a.usage = map[string]usageSample{}
	}
	a.usage[vol] = usageSample{at: time.Now(), full: full}
	a.mu.Unlock()
	if err != nil && ctx.Err() == nil {
		a.log.Warn("statfs", "mount", vol, "err", err)
	}
	return full
}

func (a *Agent) offlineLoop(ctx context.Context) {
	interval := a.cfg.Policy.Offline.Interval.D()
	if interval <= 0 {
		interval = 24 * time.Hour
	}
	// Membership has to exist before a gateway can decide it leads the scan.
	// The minute tick notices a pause lifting, so a walk that was skipped
	// starts again without waiting out the whole interval.
	var last time.Time
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			last = a.maybeScan(ctx, last, interval)
		case <-tick.C:
			last = a.maybeScan(ctx, last, interval)
		}
	}
}

func (a *Agent) maybeScan(ctx context.Context, last time.Time, interval time.Duration) time.Time {
	if a.tierPaused(ctx) && a.cfg.Archive.Endpoint == "" {
		return last
	}
	if !last.IsZero() && time.Since(last) < interval {
		return last
	}
	a.runScan(ctx)
	return time.Now()
}

func (a *Agent) runScan(ctx context.Context) {
	// With no tape endpoint a pause has nothing to discover, so the walk
	// waits. Recalls and user archive xattrs still need the walk.
	if a.tierPaused(ctx) && a.cfg.Archive.Endpoint == "" {
		return
	}
	a.refreshRate(ctx)
	if !a.scanLeader() {
		return
	}
	if a.cfg.Policy.Offline.Reconcile {
		for _, m := range a.cfg.CephMounts() {
			if hot, _ := a.cfg.Pools(m); hot == "" {
				a.log.Warn("reconcile promotes nothing until hot_pool is set", "mount", m)
			}
		}
	}
	queued := 0
	for _, vol := range a.cfg.CephMounts() {
		n, err := a.scanMount(ctx, vol)
		queued += n
		if err != nil && ctx.Err() == nil {
			a.log.Warn("offline scan", "mount", vol, "queued", n, "err", err)
		}
	}
	a.log.Info("offline scan", "queued", queued)
}

func (a *Agent) scanMount(ctx context.Context, vol string) (int, error) {
	full := a.diskFull(ctx, vol)
	set := a.cfg.OfflineSet(full)
	now := time.Now()
	tiering := filepath.Join(vol, ".tiering")
	reconcile := a.cfg.Policy.Offline.Reconcile
	queued := 0
	stamp := set.Stamp(full)
	if a.cfg.Policy.Archive.Enabled || a.cfg.Archive.Endpoint != "" {
		stamp += a.cfg.ArchiveRule().Stamp()
	}
	err := scan.Walk(ctx, a.fs, a.store, vol, stamp,
		func(path string) bool {
			return under(tiering, path) || a.inArchive(path)
		},
		func(path string, info fsys.Info) bool {
			if reconcile || a.cfg.Policy.Archive.Enabled || a.cfg.Archive.Endpoint != "" {
				return true
			}
			return set.Match(a.meta(path, info), now)
		},
		func(path string, info fsys.Info) {
			if a.consider(ctx, set, path, info, now, full) {
				queued++
			}
		},
	)
	return queued, err
}

func (a *Agent) meta(path string, info fsys.Info) policy.Meta {
	return policy.Meta{
		Name: filepath.Base(path), Path: a.relPath(path), Size: info.Size,
		Access: info.AccessTime, Modify: info.ModTime,
	}
}

// relPath is path relative to the CephFS mount that holds it.
// Subtree rules are written against that relative path.
func (a *Agent) relPath(path string) string {
	root, ok := a.volumeOf(path)
	if !ok {
		root = a.cfg.Mount
	}
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." {
		return ""
	}
	return rel
}

// consider queues a move when reconcile is on and the layout pool disagrees
// with the offline policy. Otherwise it queues a demotion for a match.
func (a *Agent) consider(ctx context.Context, set policy.Set, path string, info fsys.Info, now time.Time, full bool) bool {
	c := probe.Candidate{Path: path, Dev: info.Dev, Inode: info.Inode, Size: info.Size}
	vol, ok := a.volIndex(path)
	if !ok {
		return false
	}
	mount, ok := a.volumeOf(path)
	if !ok {
		return false
	}
	hot, warm := a.cfg.Pools(mount)
	paused := a.tierPaused(ctx)
	if a.cfg.Archive.Endpoint != "" {
		if to, recall, hand, ok := a.tapeAction(path, info, now); ok {
			if paused && to != record.TargetRecall && !hand {
				return false
			}
			if to == record.TargetRecall && recall == "capacity" && warm == "" {
				return false
			}
			return a.queueTape(ctx, vol, c, to, recall, hand)
		}
	}
	if paused {
		return false
	}
	wantCold := set.Match(a.meta(path, info), now)
	if !a.cfg.Policy.Offline.Reconcile {
		if !wantCold || warm == "" {
			return false
		}
		a.queue(ctx, vol, c)
		return true
	}
	onCold, known := a.layoutTier(path)
	if !known {
		return false
	}
	toHot, move := policy.Correct(wantCold, onCold, full, hot != "")
	if move && !toHot && warm == "" {
		return false
	}
	if move {
		target := record.TargetCold
		if toHot {
			target = record.TargetHot
		}
		return a.queueDirected(ctx, vol, c, target)
	}
	a.alignRecord(ctx, vol, c.Inode, wantCold, onCold)
	return false
}

// layoutTier reports whether the file's bytes are on the cold pool.
// A missing attribute is treated as hot. A pool that is neither hot nor
// cold is unknown, and the scan leaves that file alone.
func (a *Agent) layoutTier(path string) (onCold, known bool) {
	mount, ok := a.volumeOf(path)
	if !ok {
		mounts := a.cfg.CephMounts()
		if len(mounts) == 0 {
			return false, false
		}
		mount = mounts[0]
	}
	hot, warm := a.cfg.Pools(mount)
	raw, err := a.fs.Xattr(path, fsys.LayoutPoolXattr)
	if err != nil {
		return false, true
	}
	pool := strings.Trim(raw, "\x00 ")
	if pool == "" {
		return false, true
	}
	if warm != "" && pool == warm {
		return true, true
	}
	if hot != "" && pool == hot {
		return false, true
	}
	return false, false
}

// tapeAction reports a tape copy or a recall. An archived file is not
// demoted or promoted by the pool policy.
// tapeAction reports a tape copy or a recall. hand is a user xattr, which
// a cluster pause still honours. Policy matches are not hand requests.
func (a *Agent) tapeAction(path string, info fsys.Info, now time.Time) (to, recall string, hand, ok bool) {
	if archive.OnTape(a.fs, path) {
		if dest, yes := archive.RecallTo(a.fs, path); yes {
			return record.TargetRecall, dest, true, true
		}
		return "", "", false, false
	}
	if archive.Requested(a.fs, path) {
		return record.TargetArchive, "", true, true
	}
	if !a.cfg.Policy.Archive.Enabled {
		return "", "", false, false
	}
	if len(a.cfg.Policy.HotExtensions) > 0 &&
		!(policy.Set{Hot: a.cfg.Policy.HotExtensions}).Match(policy.Meta{Name: filepath.Base(path), Size: 1}, now) {
		return "", "", false, false
	}
	root, ok := a.volumeOf(path)
	if !ok {
		root = a.cfg.Mount
	}
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return "", "", false, false
	}
	rule := a.cfg.ArchiveRule()
	if rule.Match(rel, filepath.Base(path), info.Size, info.AccessTime, info.ModTime, now) {
		return record.TargetArchive, "", false, true
	}
	return "", "", false, false
}

func (a *Agent) queueTape(ctx context.Context, vol int, c probe.Candidate, to, recall string, hand bool) bool {
	now := time.Now().UnixNano()
	rec := record.File{
		Path: c.Path, Vol: vol, Dev: c.Dev, Inode: c.Inode, Size: c.Size,
		Seen: now, Target: to, RecallTo: recall, Force: true, Manual: hand,
	}
	switch to {
	case record.TargetArchive:
		rec.State = record.StateArchive
		rec.Tier = "disk"
	case record.TargetRecall:
		rec.State = record.StateRecall
		rec.Tier = "archive"
	default:
		return false
	}
	buf, err := rec.Marshal()
	if err != nil {
		return false
	}
	key := record.FileKey(vol, c.Inode)
	if _, err := a.store.Create(ctx, key, buf); err == nil {
		a.enqueue(key)
		return true
	} else if !errors.Is(err, store.ErrConflict) {
		a.log.Warn("queue archive", "path", c.Path, "err", err)
		return false
	}
	raw, rev, err := a.store.Get(ctx, key)
	if err != nil {
		return false
	}
	cur, err := record.Unmarshal(raw)
	if err != nil {
		return false
	}
	switch cur.State {
	case record.StateClaimed, record.StateMigrating:
		return false
	case record.StateArchive:
		if to == record.TargetArchive && (!hand || cur.Manual) {
			return false
		}
	case record.StateRecall:
		if to == record.TargetRecall && cur.RecallTo == recall {
			return false
		}
	case record.StateArchived:
		if to != record.TargetRecall {
			return false
		}
	}
	cur.Path = rec.Path
	cur.Size = rec.Size
	cur.Seen = now
	cur.Target = rec.Target
	cur.RecallTo = rec.RecallTo
	cur.Recalled = false
	cur.Force = true
	cur.Manual = rec.Manual
	cur.State = rec.State
	cur.Tier = rec.Tier
	cur.Owner = ""
	cur.Fence = ""
	cur.LeaseUntil = 0
	cur.Attempts = 0
	cur.NotBefore = 0
	cur.LastError = ""
	buf, err = cur.Marshal()
	if err != nil {
		return false
	}
	if _, err := a.store.CAS(ctx, key, buf, rev); err != nil {
		return false
	}
	a.enqueue(key)
	return true
}

func (a *Agent) queueDirected(ctx context.Context, vol int, c probe.Candidate, to string) bool {
	promote := to == record.TargetHot
	now := time.Now().UnixNano()
	rec := record.File{
		Path: c.Path, Vol: vol, Dev: c.Dev, Inode: c.Inode, Size: c.Size,
		Seen: now, Target: record.TargetCold, State: record.StateHot, Tier: "hot",
	}
	if promote {
		rec.Target = record.TargetHot
		rec.State = record.StatePromote
		rec.Tier = "cold"
		rec.Force = true
	}
	buf, err := rec.Marshal()
	if err != nil {
		return false
	}
	key := record.FileKey(vol, c.Inode)
	if _, err := a.store.Create(ctx, key, buf); err == nil {
		a.enqueue(key)
		return true
	} else if !errors.Is(err, store.ErrConflict) {
		a.log.Warn("queue file", "path", c.Path, "err", err)
		return false
	}
	raw, rev, err := a.store.Get(ctx, key)
	if err != nil {
		return false
	}
	cur, err := record.Unmarshal(raw)
	if err != nil {
		return false
	}
	switch cur.State {
	case record.StateClaimed, record.StateMigrating:
		return false
	case record.StateHot:
		if !promote {
			return false
		}
	case record.StatePromote:
		if promote {
			return false
		}
	case record.StateCold:
		if !promote {
			return false
		}
	case record.StatePromoted:
		if promote {
			return false
		}
	}
	cur.Path = rec.Path
	cur.Size = rec.Size
	cur.Seen = now
	cur.Target = rec.Target
	cur.Recalled = false
	cur.Force = rec.Force
	cur.State = rec.State
	cur.Tier = rec.Tier
	cur.Owner = ""
	cur.Fence = ""
	cur.LeaseUntil = 0
	cur.Attempts = 0
	cur.NotBefore = 0
	cur.LastError = ""
	buf, err = cur.Marshal()
	if err != nil {
		return false
	}
	if _, err := a.store.CAS(ctx, key, buf, rev); err != nil {
		return false
	}
	a.enqueue(key)
	return true
}

// alignRecord drops a queued move that the policy no longer wants.
// consider calls this only when it is not queueing a copy, including when
// fullness or a missing hot pool blocks a promotion.
func (a *Agent) alignRecord(ctx context.Context, vol int, ino uint64, wantCold, onCold bool) {
	key := record.FileKey(vol, ino)
	raw, rev, err := a.store.Get(ctx, key)
	if err != nil {
		return
	}
	cur, err := record.Unmarshal(raw)
	if err != nil {
		return
	}
	switch cur.State {
	case record.StateHot, record.StateError:
		if !onCold && wantCold {
			return
		}
		if onCold {
			cur.State = record.StateCold
			cur.Tier = "cold"
			cur.Target = record.TargetCold
			cur.Force = false
			cur.LastError = ""
		} else {
			cur.State = record.StateSkipped
			cur.LastError = "reconcile: policy keeps the file on the hot pool"
		}
	case record.StatePromote:
		if onCold {
			cur.State = record.StateCold
			cur.Tier = "cold"
			cur.Target = record.TargetCold
			cur.Force = false
			cur.LastError = ""
		} else {
			cur.State = record.StateSkipped
			cur.LastError = "reconcile: file is already on the hot pool"
		}
	default:
		return
	}
	cur.Owner = ""
	cur.Fence = ""
	cur.LeaseUntil = 0
	buf, err := cur.Marshal()
	if err != nil {
		return
	}
	_, _ = a.store.CAS(ctx, key, buf, rev)
}

func (a *Agent) scanLeader() bool {
	ids := a.liveIDs()
	if len(ids) == 0 {
		return false
	}
	sort.Strings(ids)
	return ids[0] == a.id
}

func (a *Agent) heartbeats(ctx context.Context) {
	a.writeBeat(ctx)
	t := time.NewTicker(heartbeatEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			a.writeBeat(ctx)
		}
	}
}

func (a *Agent) writeBeat(ctx context.Context) {
	buf, err := json.Marshal(a.beat(time.Now()))
	if err != nil {
		return
	}
	if _, err := a.store.Put(ctx, record.GatewayKey(a.id), buf); err != nil {
		a.log.Warn("heartbeat", "err", err)
	}
}

func (a *Agent) refreshRate(ctx context.Context) {
	beats := a.loadBeats(ctx)
	self := a.beat(time.Now())
	found := false
	for i := range beats {
		if beats[i].ID == self.ID {
			beats[i] = self
			found = true
		}
	}
	if !found {
		beats = append(beats, self)
	}
	ids := make([]string, len(beats))
	for i, b := range beats {
		ids[i] = b.ID
	}
	a.mu.Lock()
	a.live = ids
	a.mu.Unlock()
	bps, fps := rate.Effective(a.id, membership.Nodes(beats))
	a.lim.Set(bps, fps)
	if bps != a.lastBps || fps != a.lastFps {
		a.log.Info("rate share", "bytes_per_sec", bps, "files_per_sec", fps, "gateways", len(beats))
		a.lastBps, a.lastFps = bps, fps
	}
}

func (a *Agent) loadBeats(ctx context.Context) []membership.Beat {
	kvs, err := a.store.List(ctx, "gw.")
	if err != nil {
		return nil
	}
	var beats []membership.Beat
	for _, kv := range kvs {
		var b membership.Beat
		if json.Unmarshal(kv.Value, &b) != nil {
			continue
		}
		beats = append(beats, b)
	}
	return membership.Live(beats, time.Now(), memberTTL)
}

func (a *Agent) beat(now time.Time) membership.Beat {
	a.mu.Lock()
	queued := len(a.pending)
	a.mu.Unlock()
	demand := 0
	if queued > 0 || a.active.Load() > 0 {
		demand = 1
	}
	return membership.Beat{
		ID:        a.id,
		LocalBps:  a.cfg.Gateway.MaxBytesPerSec,
		LocalFps:  a.cfg.Gateway.MaxFilesPerSec,
		GlobalBps: a.cfg.Global.MaxBytesPerSec,
		GlobalFps: a.cfg.Global.MaxFilesPerSec,
		MaxTasks:  a.cfg.Gateway.MaxTasks,
		Demand:    demand,
		Active:    int(a.active.Load()),
		At:        now.UnixNano(),
	}
}

func (a *Agent) liveIDs() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.live...)
}

// holdForResume reports a claimable automatic record. launch puts it back
// on the local queue so the pause does not drop it.
func (a *Agent) holdForResume(ctx context.Context, key string) bool {
	raw, _, err := a.store.Get(ctx, key)
	if err != nil {
		return false
	}
	rec, err := record.Unmarshal(raw)
	if err != nil || !claimable(rec, time.Now()) {
		return false
	}
	return !rec.Manual && !rec.ToRecall()
}

const controlFresh = time.Second

func (a *Agent) tierPaused(ctx context.Context) bool {
	return a.controlState(ctx).TierPaused
}

func (a *Agent) backupPaused(ctx context.Context) bool {
	return a.controlState(ctx).BackupPaused
}

// controlState caches the cluster pause for a second. A read error keeps
// the last value, and a missing document is not a pause.
func (a *Agent) controlState(ctx context.Context) control.State {
	a.mu.Lock()
	cur := a.ctrl
	fresh := !a.ctrlAt.IsZero() && time.Since(a.ctrlAt) < controlFresh
	a.mu.Unlock()
	if fresh {
		return cur
	}
	st, err := control.Load(ctx, a.store)
	if err != nil {
		a.mu.Lock()
		a.ctrlAt = time.Now()
		a.mu.Unlock()
		if ctx.Err() == nil {
			a.log.Warn("cluster control", "err", err)
		}
		return cur
	}
	a.mu.Lock()
	prev := a.ctrl
	a.ctrl = st
	a.ctrlAt = time.Now()
	a.mu.Unlock()
	if st.TierPaused != prev.TierPaused || st.BackupPaused != prev.BackupPaused {
		a.log.Info("cluster control",
			"tier_paused", st.TierPaused, "tier_by", st.TierBy,
			"backup_paused", st.BackupPaused, "backup_by", st.BackupBy)
	}
	return st
}

func (a *Agent) enqueue(key string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.queued[key] || len(a.pending) > 100000 {
		return
	}
	a.queued[key] = true
	a.pending = append(a.pending, key)
}

func (a *Agent) takePending(n int) []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if n > len(a.pending) {
		n = len(a.pending)
	}
	out := append([]string(nil), a.pending[:n]...)
	a.pending = a.pending[n:]
	for _, key := range out {
		delete(a.queued, key)
	}
	return out
}

// onOpenQuery answers "<vol> <ino>". An unknown volume counts as open.
func (a *Agent) onOpenQuery(msg *nats.Msg) {
	var vol int
	var ino uint64
	if _, err := fmt.Sscanf(string(msg.Data), "%d %d", &vol, &ino); err != nil {
		_ = msg.Respond([]byte("1"))
		return
	}
	dev := a.localDev(vol, 0)
	if dev == 0 || (a.probe != nil && a.probe.IsOpen(dev, ino)) {
		_ = msg.Respond([]byte("1"))
		return
	}
	_ = msg.Respond([]byte("0"))
}

func (a *Agent) peersBusy(ctx context.Context, vol int, ino uint64) bool {
	if a.nc == nil {
		return false
	}
	payload := fmt.Sprintf("%d %d", vol, ino)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		busy bool
	)
	for _, id := range a.liveIDs() {
		if id == a.id {
			continue
		}
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			msg, err := a.nc.RequestWithContext(cctx, openSubject+id, []byte(payload))
			mu.Lock()
			defer mu.Unlock()
			if err != nil || len(msg.Data) == 0 || msg.Data[0] != '0' {
				busy = true
			}
		}(id)
	}
	wg.Wait()
	return busy
}

func claimable(rec record.File, now time.Time) bool {
	if rec.NotBefore > now.UnixNano() {
		return false
	}
	switch rec.State {
	case record.StateHot, record.StatePromote, record.StateArchive, record.StateRecall, "":
		return true
	default:
		return false
	}
}

func preferred(self string, live []string, ino uint64, seen, now time.Time, orphan time.Duration) bool {
	if len(live) == 0 {
		return true
	}
	ids := append([]string(nil), live...)
	sort.Strings(ids)
	if ids[int(ino%uint64(len(ids)))] == self {
		return true
	}
	return !seen.IsZero() && now.Sub(seen) >= orphan
}

func backoff(attempts int, err error) time.Duration {
	if errors.Is(err, migrate.ErrBusy) || errors.Is(err, migrate.ErrOpen) || errors.Is(err, context.Canceled) {
		return 2 * time.Second
	}
	d := time.Duration(attempts+1) * 10 * time.Second
	if d > 5*time.Minute {
		return 5 * time.Minute
	}
	if d < 2*time.Second {
		return 2 * time.Second
	}
	return d
}

func newFence() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("f%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// place maps path onto its CephFS mount. A miss re-reads the mount table
// once, in case a bind mount was added since the last sweep.
func (a *Agent) place(path string) (string, error) {
	a.mu.Lock()
	table := a.table
	a.mu.Unlock()
	placed, err := volume.Place(path, a.cfg.CephMounts(), table)
	if err == nil || len(a.cfg.Mounts) == 0 {
		return placed, err
	}
	if rerr := a.reloadTable(); rerr != nil {
		return "", err
	}
	a.mu.Lock()
	table = a.table
	a.mu.Unlock()
	return volume.Place(path, a.cfg.CephMounts(), table)
}

func (a *Agent) reloadTable() error {
	table, err := volume.Load()
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.table = table
	a.devs = nil
	a.mu.Unlock()
	return nil
}

func (a *Agent) volumeOf(path string) (string, bool) {
	return volume.Containing(a.cfg.CephMounts(), path)
}

func (a *Agent) volIndex(path string) (int, bool) {
	return volume.Index(a.cfg.CephMounts(), path)
}

// localDev is this gateway's device number for the volume at index vol.
// fallback is used when the mount cannot be stat'ed.
func (a *Agent) localDev(vol int, fallback uint64) uint64 {
	a.mu.Lock()
	dev, ok := a.devs[vol]
	a.mu.Unlock()
	if ok {
		return dev
	}
	mounts := a.cfg.CephMounts()
	if vol < 0 || vol >= len(mounts) {
		return fallback
	}
	info, err := a.fs.Stat(mounts[vol])
	if err != nil {
		return fallback
	}
	a.mu.Lock()
	if a.devs == nil {
		a.devs = map[int]uint64{}
	}
	a.devs[vol] = info.Dev
	a.mu.Unlock()
	return info.Dev
}

// onVolume rewrites a bind-mount path onto its CephFS mount and rejects the
// scratch directory on that mount.
func (a *Agent) onVolume(path string) (placed, vol string, ok bool) {
	placed, err := a.place(path)
	if err != nil {
		return "", "", false
	}
	vol, ok = a.volumeOf(placed)
	if !ok || under(filepath.Join(vol, ".tiering"), placed) || a.inArchive(path) || a.inArchive(placed) {
		return "", "", false
	}
	return placed, vol, true
}

// inArchive reports a path inside backup.archive_dir. Images stored on a
// CephFS stay out of the migration walk. The directory's .nobackup file
// keeps hpack from archiving them again.
func (a *Agent) inArchive(path string) bool {
	dir := a.cfg.Backup.ArchiveDir
	if backup.Remote(dir) {
		return false
	}
	dir = filepath.Clean(dir)
	if dir == "" || dir == "." || !a.archiveOnVolume(dir) {
		return false
	}
	if under(dir, path) {
		return true
	}
	placed, err := a.place(dir)
	if err != nil || placed == dir {
		return false
	}
	return under(placed, path)
}

func (a *Agent) archiveOnVolume(dir string) bool {
	if a.cfg.Mount != "" && under(a.cfg.Mount, dir) {
		return true
	}
	for _, m := range a.cfg.CephMounts() {
		if under(m, dir) {
			return true
		}
	}
	return false
}

func under(root, path string) bool {
	root = filepath.Clean(root)
	path = filepath.Clean(path)
	if path == root {
		return true
	}
	return strings.HasPrefix(path, root+string(filepath.Separator))
}
