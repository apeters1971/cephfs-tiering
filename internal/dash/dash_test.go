package dash

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/membership"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
	"cephfs-tiering/internal/store/memstore"
	"cephfs-tiering/internal/version"
)

func TestClusterTimelineAddsEveryGateway(t *testing.T) {
	ctx := context.Background()
	st := memstore.New()
	a := NewSeries()
	if err := a.Bind(ctx, "gw-1", st); err != nil {
		t.Fatal(err)
	}
	a.NoteTier(true, 10, false)
	b := NewSeries()
	if err := b.Bind(ctx, "gw-2", st); err != nil {
		t.Fatal(err)
	}
	b.NoteTier(true, 20, false)
	b.NoteTier(false, 1, false)
	b.NoteBackup("incremental", 40)
	restarted := NewSeries()
	if err := restarted.Bind(ctx, "gw-1", st); err != nil {
		t.Fatal(err)
	}
	local := restarted.Tier()
	if local[len(local)-1].OK != 1 || local[len(local)-1].Bytes != 10 {
		t.Fatalf("reloaded %+v", local[len(local)-1])
	}
	view, err := Snapshot(ctx, "gw-2", st)
	if err != nil {
		t.Fatal(err)
	}
	last := view.Timeline[len(view.Timeline)-1]
	if last.OK != 2 || last.Fail != 1 || last.Bytes != 30 || last.Migrate != 2 || last.MigrateFail != 1 || last.Recall != 0 {
		t.Fatalf("cluster %+v", last)
	}
	bk := view.BackupTimeline[len(view.BackupTimeline)-1]
	if bk.Incr != 1 || bk.Bytes != 40 {
		t.Fatalf("backup cluster %+v", bk)
	}
}

type unavailableStore struct {
	store.Store
	fails int
}

func (u *unavailableStore) Get(ctx context.Context, key string) ([]byte, uint64, error) {
	if u.fails > 0 {
		u.fails--
		return nil, 0, fmt.Errorf("%w: nats: no responders available for request", store.ErrUnavailable)
	}
	return u.Store.Get(ctx, key)
}

func TestBindRetriesWhileJetStreamHasNoLeader(t *testing.T) {
	ctx := context.Background()
	st := &unavailableStore{Store: memstore.New(), fails: 2}
	s := NewSeries()
	if err := s.Bind(ctx, "gw-1", st); err != nil {
		t.Fatal(err)
	}
	if st.fails != 0 {
		t.Fatalf("retries left %d", st.fails)
	}
	s.NoteTier(true, 10, false)
	last := s.Tier()
	if last[len(last)-1].OK != 1 {
		t.Fatalf("tier %+v", last[len(last)-1])
	}
}

func TestBindDoesNotRetryARealError(t *testing.T) {
	ctx := context.Background()
	start := time.Now()
	err := NewSeries().Bind(ctx, "gw-1", errStore{})
	if err == nil || errors.Is(err, store.ErrUnavailable) {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("retried a permanent error for %s", time.Since(start))
	}
}

type errStore struct{ store.Store }

func (errStore) Get(context.Context, string) ([]byte, uint64, error) {
	return nil, 0, errors.New("boom")
}

func TestSeriesKeepsTheLatestBucket(t *testing.T) {
	s := NewSeries()
	s.NoteTier(true, 100, false)
	s.NoteTier(false, 5, false)
	s.NoteTier(true, 8, true)
	s.NoteTier(false, 2, true)
	s.NoteBackup("full", 1000)
	s.NoteBackup("incremental", 40)
	s.NoteBackup("failed", 9)
	tier := s.Tier()
	last := tier[len(tier)-1]
	if last.OK != 2 || last.Fail != 2 || last.Bytes != 108 {
		t.Fatalf("tier %+v", last)
	}
	if last.Migrate != 1 || last.MigrateFail != 1 || last.MigrateBytes != 100 || last.Recall != 1 || last.RecallBytes != 8 || last.RecallFail != 1 || last.RecallFailBytes != 2 {
		t.Fatalf("split %+v", last)
	}
	back := s.Backup()
	got := back[len(back)-1]
	if got.Full != 1 || got.Incr != 1 || got.OK != 2 || got.Fail != 1 || got.Bytes != 1040 {
		t.Fatalf("backup %+v", got)
	}
}

func TestSnapshotCountsRecords(t *testing.T) {
	st := memstore.New()
	ctx := context.Background()
	putFile(t, st, record.File{Path: "/a", Dev: 1, Inode: 1, Size: 10, State: record.StateHot})
	putFile(t, st, record.File{Path: "/b", Dev: 1, Inode: 2, Size: 20, State: record.StateMigrating, Owner: "gw-1"})
	putFile(t, st, record.File{Path: "/c", Dev: 1, Inode: 3, Size: 30, State: record.StateCold})
	putFile(t, st, record.File{Path: "/e", Dev: 1, Inode: 5, Vol: 1, Size: 100, State: record.StatePromoted, Recalled: true})
	putFile(t, st, record.File{Path: "/d", Dev: 1, Inode: 4, Size: 40, State: record.StateError, LastError: "pool full"})
	started := time.Now().Add(-2 * time.Minute).UnixNano()
	raw, _ := json.Marshal(backup.State{
		Path: "/home/a", Owner: "gw-1", Base: "full-1", BaseBytes: 1000, BaseCompressed: 250,
		BaseFiles: 10, BaseSquash: 7, BaseZipFiles: 3,
		Incr: "incr-1", IncrBytes: 400, IncrCompressed: 40, IncrImage: 50, TreeBytes: 5000,
		IncrFiles: 4, IncrSquash: 1, IncrZipFiles: 3,
		BusyUntil: time.Now().Add(time.Minute).UnixNano(),
		Started:   started, Progress: "Squashfs: 12.5% 100/800 files",
	})
	if _, err := st.Create(ctx, backup.Key("home/a"), raw); err != nil {
		t.Fatal(err)
	}
	beat, _ := json.Marshal(membership.Beat{ID: "gw-1", Active: 1, MaxTasks: 2, Demand: 3, At: time.Now().UnixNano()})
	if _, err := st.Put(ctx, record.GatewayKey("gw-1"), beat); err != nil {
		t.Fatal(err)
	}
	view, err := Snapshot(ctx, "gw-1", st)
	if err != nil {
		t.Fatal(err)
	}
	if view.Tiering.Queued != 1 || view.Tiering.Running != 1 || view.Tiering.Executed != 2 || view.Tiering.Failed != 1 {
		t.Fatalf("tier %+v", view.Tiering)
	}
	if view.Tiering.BytesWait != 30 || view.Tiering.BytesDone != 130 {
		t.Fatalf("bytes %+v", view.Tiering)
	}
	if view.Tiering.Migrate != 3 || view.Tiering.MigrateBytes != 60 || view.Tiering.Recall != 1 || view.Tiering.RecallBytes != 100 {
		t.Fatalf("split %+v", view.Tiering)
	}
	if view.Tiering.ByState["cold"] != 1 || view.Tiering.ByState["hot"] != 1 {
		t.Fatalf("by_state %+v", view.Tiering.ByState)
	}
	if view.Tiering.Queue.HotToWarm.Files != 1 || view.Tiering.Queue.HotToWarm.Bytes != 10 {
		t.Fatalf("queue %+v", view.Tiering.Queue)
	}
	if v0 := view.Tiering.ByVol[0]; v0.Queued != 1 || v0.Running != 1 || v0.Executed != 1 || v0.Failed != 1 || v0.Bytes != 30 || v0.Migrate != 3 || v0.MigrateBytes != 60 || v0.Recall != 0 {
		t.Fatalf("by_vol %+v", v0)
	}
	if v1 := view.Tiering.ByVol[1]; v1.Recall != 1 || v1.RecallBytes != 100 || v1.Migrate != 0 {
		t.Fatalf("recall vol %+v", v1)
	}
	if len(view.Tiering.Active) != 1 || view.Tiering.Active[0].Path != "/b" || view.Tiering.Active[0].Owner != "gw-1" {
		t.Fatalf("tier active %+v", view.Tiering.Active)
	}
	if len(view.Tiering.Errors) != 1 || view.Tiering.Errors[0].Path != "/d" || view.Tiering.Errors[0].Error != "pool full" {
		t.Fatalf("tier errors %+v", view.Tiering.Errors)
	}
	if view.Backup.Trees != 1 || view.Backup.Running != 1 || view.Backup.FullBytes != 1000 || view.Backup.IncrBytes != 450 || view.Backup.TreeBytes != 5000 || view.Backup.BackupBytes != 290 {
		t.Fatalf("backup %+v", view.Backup)
	}
	if view.Backup.Files != 14 || view.Backup.SquashFiles != 8 || view.Backup.ZipFiles != 6 {
		t.Fatalf("files %+v", view.Backup)
	}
	if len(view.Backup.Active) != 1 || view.Backup.Active[0].Kind != "incremental" || view.Backup.Active[0].Progress != "Squashfs: 12.5% 100/800 files" || view.Backup.Active[0].Started != started/int64(time.Second) {
		t.Fatalf("active %+v", view.Backup.Active)
	}
	if view.Gateways != 1 || len(view.GatewayList) != 1 || !view.GatewayList[0].Self || !view.GatewayList[0].Live {
		t.Fatalf("gateways %d %+v", view.Gateways, view.GatewayList)
	}
}

func TestSnapshotReportsOutstandingBackupsAndFailures(t *testing.T) {
	st := memstore.New()
	ctx := context.Background()
	now := time.Now()
	putBackup(t, st, "new", backup.State{Path: "/home/new"})
	putBackup(t, st, "later", backup.State{
		Path: "/home/later", Base: "full-1", NextRun: now.Add(time.Hour).UnixNano(),
	})
	putBackup(t, st, "due", backup.State{
		Path: "/home/due", Owner: "gw-2", Base: "full-1", NextRun: now.Add(-time.Second).UnixNano(),
	})
	putBackup(t, st, "bad", backup.State{
		Path: "/home/bad", Owner: "gw-1", Base: "full-1", Incr: "incr-1",
		NextRun: now.Add(15 * time.Minute).UnixNano(), LastError: "hpack: exit status 1",
	})
	putBackup(t, st, "nofull", backup.State{
		Path: "/home/nofull", LastError: "hpack: exit status 1", NextRun: now.Add(15 * time.Minute).UnixNano(),
	})
	putBackup(t, st, "run", backup.State{
		Path: "/home/run", Owner: "gw-1", BusyUntil: now.Add(time.Minute).UnixNano(), LastError: "old",
	})
	putBackup(t, st, "merge", backup.State{
		Path: "/home/merge", Owner: "gw-3", Base: "full-1", Incr: "incr-1", PendingMerge: true,
		LastError: "unsquashfs failed for base archive",
	})
	view, err := Snapshot(ctx, "gw-1", st)
	if err != nil {
		t.Fatal(err)
	}
	b := view.Backup
	if b.FullDue != 2 || b.IncrDue != 2 || b.Failed != 3 || b.Running != 1 || b.Merging != 1 {
		t.Fatalf("backup %+v", b)
	}
	if len(b.Failures) != 3 || b.Failures[0].Path != "/home/bad" || b.Failures[0].Kind != "incremental" || b.Failures[0].Error != "hpack: exit status 1" {
		t.Fatalf("failures %+v", b.Failures)
	}
	if b.Failures[1].Path != "/home/merge" || b.Failures[1].Kind != "merge" || b.Failures[1].Owner != "gw-3" || b.Failures[1].Error != "unsquashfs failed for base archive" {
		t.Fatalf("failures %+v", b.Failures)
	}
	if b.Failures[2].Path != "/home/nofull" || b.Failures[2].Kind != "full" {
		t.Fatalf("failures %+v", b.Failures)
	}
	if len(b.Active) != 1 || b.Active[0].Path != "/home/run" || b.Active[0].Kind != "full" {
		t.Fatalf("active %+v", b.Active)
	}
}

func TestSnapshotSplitsQueuedFilesByTier(t *testing.T) {
	st := memstore.New()
	ctx := context.Background()
	putFile(t, st, record.File{Path: "/hot", Inode: 1, Size: 10, State: record.StateHot})
	putFile(t, st, record.File{Path: "/warm", Inode: 2, Size: 20, State: record.StatePromote, Target: record.TargetHot})
	putFile(t, st, record.File{Path: "/tape", Inode: 3, Size: 30, State: record.StateArchive, Target: record.TargetArchive})
	putFile(t, st, record.File{Path: "/back-hot", Inode: 4, Size: 40, State: record.StateRecall, Target: record.TargetRecall, RecallTo: "performance"})
	putFile(t, st, record.File{Path: "/back-warm", Inode: 5, Size: 50, State: record.StateRecall, Target: record.TargetRecall, RecallTo: "capacity"})
	putFile(t, st, record.File{Path: "/running", Inode: 6, Size: 60, State: record.StateMigrating, Target: record.TargetHot})
	view, err := Snapshot(ctx, "gw-1", st)
	if err != nil {
		t.Fatal(err)
	}
	q := view.Tiering.Queue
	if q.HotToWarm.Files != 1 || q.HotToWarm.Bytes != 10 ||
		q.WarmToHot.Files != 1 || q.WarmToHot.Bytes != 20 ||
		q.DiskToTape.Files != 1 || q.DiskToTape.Bytes != 30 ||
		q.TapeToHot.Files != 1 || q.TapeToHot.Bytes != 40 ||
		q.TapeToWarm.Files != 1 || q.TapeToWarm.Bytes != 50 {
		t.Fatalf("queue %+v", q)
	}
	if view.Tiering.Queued != 5 || view.Tiering.Running != 1 {
		t.Fatalf("tier %+v", view.Tiering)
	}
}

func TestAuthAndCert(t *testing.T) {
	dir := t.TempDir()
	cert, err := EnsureCert(filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem"), "gw-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(cert.Certificate) == 0 {
		t.Fatal("empty cert")
	}
	again, err := tls.LoadX509KeyPair(filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem"))
	if err != nil || len(again.Certificate) == 0 {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dir, "k.pem"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("key mode %v", info.Mode())
	}

	st := memstore.New()
	h := basicAuth("admin", "adminsecret", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		view, err := Snapshot(r.Context(), "gw-1", st)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_ = json.NewEncoder(w).Encode(view)
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatal(rec.Code)
	}
	req.SetBasicAuth("admin", "nope")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatal(rec.Code)
	}
	req.SetBasicAuth("admin", "adminsecret")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		b, _ := io.ReadAll(rec.Body)
		t.Fatalf("%d %s", rec.Code, b)
	}
}

func TestStartServesThePage(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := config.Config{NodeID: "gw-1"}
	cfg.Dashboard.Listen = "127.0.0.1:0"
	cfg.Dashboard.User = "admin"
	cfg.Dashboard.Password = "adminsecret"
	cfg.Dashboard.Cert = filepath.Join(dir, "c.pem")
	cfg.Dashboard.Key = filepath.Join(dir, "k.pem")
	addr, err := Start(ctx, cfg, memstore.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	var res *http.Response
	for i := 0; i < 20; i++ {
		req, err := http.NewRequest(http.MethodGet, "https://"+addr+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth("admin", "adminsecret")
		res, err = client.Do(req)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if res == nil {
		t.Fatal("dashboard did not accept a connection")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.StatusCode)
	}
	body, _ := io.ReadAll(res.Body)
	if !strings.Contains(string(body), "Queued") || !strings.Contains(string(body), "hot → warm") || !strings.Contains(string(body), "Configuration") || !strings.Contains(string(body), "Outstanding full") || !strings.Contains(string(body), "Failed backups") || !strings.Contains(string(body), "Incremental size") || !strings.Contains(string(body), "Retention") {
		t.Fatalf("page %s", body)
	}
	if !strings.Contains(string(body), `id="tier-toggle"`) || !strings.Contains(string(body), `id="backup-toggle"`) {
		t.Fatal("page has no cluster pause switches")
	}
	if !strings.Contains(string(body), `id="version-tag"`) || !strings.Contains(string(body), version.String()) {
		t.Fatal("page does not show the running version")
	}
}

func TestConfigViewShowsPoolsAndHidesSecrets(t *testing.T) {
	const doc = `
node_id: gw-1
mount: /cern/home
mounts:
  - path: /dhome00
    hot_pool: dhome00_data
    cold_pool: dhome00_data_cold
  - path: /dhome02
    cold_pool: none
hot_pool: cephfs_data
cold_pool: cephfs_data_cold
min_size: 1048576
policy:
  prefixes: ["a/alice", "b/bob"]
  realtime:
    min_bytes: 104857600
  offline:
    access_age: 720h
archive:
  endpoint: root://tape.example
  token: s3cret-tape-token
  uid: 4711
  gid: 4711
dashboard:
  user: admin
  password: dash-secret-value
backup:
  token: s3cret-backup-token
nats:
  user: ceph
  password: nats-secret-value
`
	var cfg config.Config
	if err := yaml.Unmarshal([]byte(doc), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.ApplyDefaults()
	view := Describe(cfg)
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	body := string(raw)
	for _, secret := range []string{"s3cret-tape-token", "s3cret-backup-token", "dash-secret-value", "nats-secret-value", "password"} {
		if strings.Contains(body, secret) {
			t.Fatalf("config view contains %q", secret)
		}
	}
	if !view.Archive.TokenSet || !view.Backup.TokenSet {
		t.Fatal("token flag")
	}
	if len(view.Filesystems) != 2 {
		t.Fatalf("filesystems %+v", view.Filesystems)
	}
	home := view.Filesystems[0]
	if home.Path != "/dhome00" || home.HotPool != "dhome00_data" || home.WarmPool != "dhome00_data_cold" || home.WarmDisabled {
		t.Fatalf("dhome00 %+v", home)
	}
	off := view.Filesystems[1]
	if off.Path != "/dhome02" || off.HotPool != "dhome02_data" || off.WarmPool != "" || !off.WarmDisabled {
		t.Fatalf("dhome02 %+v", off)
	}
	if view.Policy.WholeMount || len(view.Policy.Prefixes) != 2 || view.Policy.OfflineAccessAge != "720h" {
		t.Fatalf("policy %+v", view.Policy)
	}
	if view.Version != version.String() || view.Version == "" {
		t.Fatalf("version %q", view.Version)
	}
	if view.MinIdle != "30s" || view.StableWindow != "2s" {
		t.Fatalf("idle %q stable %q", view.MinIdle, view.StableWindow)
	}
	if view.Filesystems[0].TempDir != "/dhome00/.tiering/tmp" {
		t.Fatal(view.Filesystems[0].TempDir)
	}

	h := &handler{node: cfg.NodeID, store: memstore.New(), cfg: cfg}
	req := httptest.NewRequest(http.MethodGet, "/api/config", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatal(rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"warm_disabled":true`) {
		t.Fatalf("body %s", rec.Body.String())
	}
}

func TestSnapshotPlotsRetention(t *testing.T) {
	st := memstore.New()
	failed := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC).UnixNano()
	putBackup(t, st, "home/a", backup.State{
		Path: "/cern/home/a/alice",
		Base: "full-2026-12-01_00-00-00",
		Incrs: []backup.Snap{{
			Name: "incr-2026-12-12_00-00-00", Ref: "full-2026-12-01_00-00-00",
		}},
		Incr: "incr-2026-12-15_00-00-00", IncrBytes: 0, IncrImage: 4096,
		LastError: "unsquashfs failed", FailedAt: failed,
	})
	view, err := Snapshot(context.Background(), "gw-1", st)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Backup.Rows) != 1 || view.Backup.Rows[0] != "/cern/home/a/alice" {
		t.Fatalf("rows %+v", view.Backup.Rows)
	}
	if view.Backup.IncrBytes != 4096 {
		t.Fatalf("incremental bytes %d", view.Backup.IncrBytes)
	}
	got := map[string]int{}
	for _, m := range view.Backup.Marks {
		got[m.Kind]++
		if m.Path != "/cern/home/a/alice" {
			t.Fatalf("mark %+v", m)
		}
	}
	if got["full"] != 1 || got["incremental"] != 2 || got["failed"] != 1 {
		t.Fatalf("marks %+v", view.Backup.Marks)
	}
}

func putBackup(t *testing.T, st *memstore.Store, rel string, rec backup.State) {
	t.Helper()
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(context.Background(), backup.Key(rel), raw); err != nil {
		t.Fatal(err)
	}
}

func TestControlSwitchIsShared(t *testing.T) {
	st := memstore.New()
	h := &handler{node: "gw-1", store: st, cfg: config.Config{NodeID: "gw-1"}}
	post := func(body string) ControlStatus {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/control", strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%d %s", rec.Code, rec.Body.String())
		}
		var got ControlStatus
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	got := post(`{"tier_paused":true}`)
	if !got.TierPaused || got.TierBy != "gw-1" || got.TierAt == "" || got.BackupPaused {
		t.Fatalf("%+v", got)
	}
	got = post(`{"backup_paused":true}`)
	if !got.TierPaused || got.TierBy != "gw-1" || !got.BackupPaused || got.BackupBy != "gw-1" {
		t.Fatalf("both %+v", got)
	}
	view, err := Snapshot(context.Background(), "gw-2", st)
	if err != nil {
		t.Fatal(err)
	}
	if !view.Control.TierPaused || !view.Control.BackupPaused || view.Control.TierBy != "gw-1" {
		t.Fatalf("snapshot %+v", view.Control)
	}
	got = post(`{"tier_paused":false}`)
	if got.TierPaused || !got.BackupPaused || got.TierBy != "gw-1" {
		t.Fatalf("resumed %+v", got)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/control", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("empty %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/control", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("get %d", rec.Code)
	}
}

func putFile(t *testing.T, st *memstore.Store, f record.File) {
	t.Helper()
	buf, err := f.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Create(context.Background(), record.FileKey(f.Vol, f.Inode), buf); err != nil {
		t.Fatal(err)
	}
}
