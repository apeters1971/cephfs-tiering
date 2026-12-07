package dash

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/membership"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store/memstore"
)

func TestClusterTimelineAddsEveryGateway(t *testing.T) {
	ctx := context.Background()
	st := memstore.New()
	a := NewSeries()
	if err := a.Bind(ctx, "gw-1", st); err != nil {
		t.Fatal(err)
	}
	a.NoteTier(true, 10)
	b := NewSeries()
	if err := b.Bind(ctx, "gw-2", st); err != nil {
		t.Fatal(err)
	}
	b.NoteTier(true, 20)
	b.NoteTier(false, 1)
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
	if last.OK != 2 || last.Fail != 1 || last.Bytes != 30 {
		t.Fatalf("cluster %+v", last)
	}
	bk := view.BackupTimeline[len(view.BackupTimeline)-1]
	if bk.Incr != 1 || bk.Bytes != 40 {
		t.Fatalf("backup cluster %+v", bk)
	}
}

func TestSeriesKeepsTheLatestBucket(t *testing.T) {
	s := NewSeries()
	s.NoteTier(true, 100)
	s.NoteTier(false, 5)
	s.NoteBackup("full", 1000)
	s.NoteBackup("incremental", 40)
	tier := s.Tier()
	last := tier[len(tier)-1]
	if last.OK != 1 || last.Fail != 1 || last.Bytes != 100 {
		t.Fatalf("tier %+v", last)
	}
	back := s.Backup()
	got := back[len(back)-1]
	if got.Full != 1 || got.Incr != 1 || got.Bytes != 1040 {
		t.Fatalf("backup %+v", got)
	}
}

func TestSnapshotCountsRecords(t *testing.T) {
	st := memstore.New()
	ctx := context.Background()
	putFile(t, st, record.File{Path: "/a", Dev: 1, Inode: 1, Size: 10, State: record.StateHot})
	putFile(t, st, record.File{Path: "/b", Dev: 1, Inode: 2, Size: 20, State: record.StateMigrating})
	putFile(t, st, record.File{Path: "/c", Dev: 1, Inode: 3, Size: 30, State: record.StateCold})
	putFile(t, st, record.File{Path: "/d", Dev: 1, Inode: 4, Size: 40, State: record.StateError})
	raw, _ := json.Marshal(backup.State{
		Path: "/home/a", Owner: "gw-1", Base: "full-1", BaseBytes: 1000,
		Incr: "incr-1", IncrBytes: 400, BusyUntil: time.Now().Add(time.Minute).UnixNano(),
	})
	if _, err := st.Create(ctx, backup.Key("home/a"), raw); err != nil {
		t.Fatal(err)
	}
	beat, _ := json.Marshal(membership.Beat{ID: "gw-1", At: time.Now().UnixNano()})
	if _, err := st.Put(ctx, record.GatewayKey("gw-1"), beat); err != nil {
		t.Fatal(err)
	}
	view, err := Snapshot(ctx, "gw-1", st)
	if err != nil {
		t.Fatal(err)
	}
	if view.Tiering.Queued != 1 || view.Tiering.Running != 1 || view.Tiering.Executed != 1 || view.Tiering.Failed != 1 {
		t.Fatalf("tier %+v", view.Tiering)
	}
	if view.Tiering.BytesWait != 30 || view.Tiering.BytesDone != 30 {
		t.Fatalf("bytes %+v", view.Tiering)
	}
	if view.Backup.Trees != 1 || view.Backup.Running != 1 || view.Backup.FullBytes != 1000 || view.Backup.IncrBytes != 400 {
		t.Fatalf("backup %+v", view.Backup)
	}
	if len(view.Backup.Active) != 1 || view.Backup.Active[0].Kind != "incremental" {
		t.Fatalf("active %+v", view.Backup.Active)
	}
	if view.Gateways != 1 {
		t.Fatal(view.Gateways)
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
	if !strings.Contains(string(body), "Queued") {
		t.Fatalf("page %s", body)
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
