package dash

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"cephfs-tiering/internal/store"
)

const (
	bucket = 15 * time.Minute
	window = 24 * time.Hour
	slots  = int(window / bucket)
)

// Point is one 15-minute step of the cluster timeline. Older steps fall
// out of the 24-hour window.
type Point struct {
	At               int64 `json:"at"`
	OK               int   `json:"ok"`
	Fail             int   `json:"fail"`
	Bytes            int64 `json:"bytes"`
	Migrate          int   `json:"migrate,omitempty"`
	MigrateBytes     int64 `json:"migrate_bytes,omitempty"`
	MigrateFail      int   `json:"migrate_fail,omitempty"`
	MigrateFailBytes int64 `json:"migrate_fail_bytes,omitempty"`
	Recall           int   `json:"recall,omitempty"`
	RecallBytes      int64 `json:"recall_bytes,omitempty"`
	RecallFail       int   `json:"recall_fail,omitempty"`
	RecallFailBytes  int64 `json:"recall_fail_bytes,omitempty"`
	Full             int   `json:"full,omitempty"`
	Incr             int   `json:"incr,omitempty"`
	Merge            int   `json:"merge,omitempty"`
}

type cell struct {
	at               int64
	ok               int
	fail             int
	bytes            int64
	migrate          int
	migrateBytes     int64
	migrateFail      int
	migrateFailBytes int64
	recall           int
	recallBytes      int64
	recallFail       int
	recallFailBytes  int64
	full             int
	incr             int
	merge            int
}

// Series is one gateway's contribution to the shared timeline. Bind writes
// it to hist.<node> so every dashboard can add the gateways together.
type Series struct {
	mu    sync.Mutex
	node  string
	store store.Store
	tier  [slots]cell
	back  [slots]cell
}

func NewSeries() *Series { return &Series{} }

func histKey(node string) string { return "hist." + node }

// getReady reads a key, retrying while JetStream has no stream leader.
// A missing key is returned as ErrNotFound. Any other error stops the loop.
func getReady(ctx context.Context, st store.Store, key string) ([]byte, uint64, error) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		raw, rev, err := st.Get(ctx, key)
		if err == nil || !errors.Is(err, store.ErrUnavailable) {
			return raw, rev, err
		}
		if time.Now().After(deadline) {
			return nil, 0, err
		}
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Bind loads this gateway's saved timeline and publishes later notes to the
// shared store. A missing record starts an empty timeline.
func (s *Series) Bind(ctx context.Context, node string, st store.Store) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.node = node
	s.store = st
	if st == nil || node == "" {
		return nil
	}
	raw, _, err := getReady(ctx, st, histKey(node))
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var doc saved
	if err := json.Unmarshal(raw, &doc); err != nil {
		return err
	}
	s.tier = doc.cells(true)
	s.back = doc.cells(false)
	return nil
}

// NoteTier records one finished migration or recall and publishes the timeline.
// recall is true when the file came back from tape. Older buckets that only
// stored a combined total are treated as migrations.
func (s *Series) NoteTier(ok bool, bytes int64, recall bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.tier[index(time.Now())]
	stamp(c)
	adoptLegacy(c)
	if ok {
		c.ok++
		c.bytes += bytes
		if recall {
			c.recall++
			c.recallBytes += bytes
		} else {
			c.migrate++
			c.migrateBytes += bytes
		}
	} else {
		c.fail++
		if recall {
			c.recallFail++
			c.recallFailBytes += bytes
		} else {
			c.migrateFail++
			c.migrateFailBytes += bytes
		}
	}
	s.publish()
}

// adoptLegacy copies a bucket written before migrations and recalls were
// counted apart. Those totals were pool and tape moves, so they become
// migrations. A bucket that already has a split is left as it is.
func adoptLegacy(c *cell) {
	if c.migrate+c.migrateFail+c.recall+c.recallFail != 0 {
		return
	}
	if c.migrateBytes+c.recallBytes+c.migrateFailBytes+c.recallFailBytes != 0 {
		return
	}
	c.migrate = c.ok
	c.migrateFail = c.fail
	c.migrateBytes = c.bytes
}

// NoteBackup records one finished archive and publishes the gateway's timeline.
// kind is full, incremental, or merge. kind "failed" counts a backup that did
// not finish; those runs add no archived bytes.
func (s *Series) NoteBackup(kind string, bytes int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.back[index(time.Now())]
	stamp(c)
	if kind == "failed" {
		c.fail++
		s.publish()
		return
	}
	c.ok++
	c.bytes += bytes
	switch kind {
	case "full":
		c.full++
	case "merge":
		c.merge++
	default:
		c.incr++
	}
	s.publish()
}

func (s *Series) Tier() []Point   { return s.points(true) }
func (s *Series) Backup() []Point { return s.points(false) }

func (s *Series) points(tier bool) []Point {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	end := bucketStart(now)
	out := make([]Point, slots)
	for i := 0; i < slots; i++ {
		at := end.Add(time.Duration(i-slots+1) * bucket)
		idx := int(at.Unix()/int64(bucket.Seconds())) % slots
		var c cell
		if tier {
			c = s.tier[idx]
		} else {
			c = s.back[idx]
		}
		p := Point{At: at.Unix()}
		if c.at == at.Unix() {
			p.OK = c.ok
			p.Fail = c.fail
			p.Bytes = c.bytes
			p.Migrate = c.migrate
			p.MigrateBytes = c.migrateBytes
			p.MigrateFail = c.migrateFail
			p.MigrateFailBytes = c.migrateFailBytes
			p.Recall = c.recall
			p.RecallBytes = c.recallBytes
			p.RecallFail = c.recallFail
			p.RecallFailBytes = c.recallFailBytes
			p.Full = c.full
			p.Incr = c.incr
			p.Merge = c.merge
		}
		out[i] = p
	}
	return out
}

func index(now time.Time) int {
	return int(now.Unix()/int64(bucket.Seconds())) % slots
}

func bucketStart(now time.Time) time.Time {
	sec := now.Unix()
	return time.Unix(sec-sec%int64(bucket.Seconds()), 0).UTC()
}

func stamp(c *cell) {
	at := bucketStart(time.Now()).Unix()
	if c.at != at {
		*c = cell{at: at}
	}
}

// publish writes this gateway's histogram. The caller holds s.mu.
func (s *Series) publish() {
	if s.store == nil || s.node == "" {
		return
	}
	buf, err := json.Marshal(saved{Tier: export(s.tier), Back: export(s.back)})
	if err != nil {
		return
	}
	_, _ = s.store.Put(context.Background(), histKey(s.node), buf)
}

type savedCell struct {
	At               int64 `json:"at"`
	OK               int   `json:"ok"`
	Fail             int   `json:"fail"`
	Bytes            int64 `json:"bytes"`
	Migrate          int   `json:"migrate,omitempty"`
	MigrateBytes     int64 `json:"migrate_bytes,omitempty"`
	MigrateFail      int   `json:"migrate_fail,omitempty"`
	MigrateFailBytes int64 `json:"migrate_fail_bytes,omitempty"`
	Recall           int   `json:"recall,omitempty"`
	RecallBytes      int64 `json:"recall_bytes,omitempty"`
	RecallFail       int   `json:"recall_fail,omitempty"`
	RecallFailBytes  int64 `json:"recall_fail_bytes,omitempty"`
	Full             int   `json:"full,omitempty"`
	Incr             int   `json:"incr,omitempty"`
	Merge            int   `json:"merge,omitempty"`
}

type saved struct {
	Tier []savedCell `json:"tier"`
	Back []savedCell `json:"back"`
}

func export(cells [slots]cell) []savedCell {
	out := make([]savedCell, 0, slots)
	for _, c := range cells {
		if c.at == 0 {
			continue
		}
		out = append(out, savedCell{
			At: c.at, OK: c.ok, Fail: c.fail, Bytes: c.bytes,
			Migrate: c.migrate, MigrateBytes: c.migrateBytes,
			MigrateFail: c.migrateFail, MigrateFailBytes: c.migrateFailBytes,
			Recall: c.recall, RecallBytes: c.recallBytes,
			RecallFail: c.recallFail, RecallFailBytes: c.recallFailBytes,
			Full: c.full, Incr: c.incr, Merge: c.merge,
		})
	}
	return out
}

func (d saved) cells(tier bool) [slots]cell {
	var out [slots]cell
	src := d.Back
	if tier {
		src = d.Tier
	}
	for _, c := range src {
		if c.At == 0 {
			continue
		}
		idx := int(c.At/int64(bucket.Seconds())) % slots
		if idx < 0 {
			idx += slots
		}
		out[idx] = cell{
			at: c.At, ok: c.OK, fail: c.Fail, bytes: c.Bytes,
			migrate: c.Migrate, migrateBytes: c.MigrateBytes,
			migrateFail: c.MigrateFail, migrateFailBytes: c.MigrateFailBytes,
			recall: c.Recall, recallBytes: c.RecallBytes,
			recallFail: c.RecallFail, recallFailBytes: c.RecallFailBytes,
			full: c.Full, incr: c.Incr, merge: c.Merge,
		}
	}
	return out
}

// ClusterTimeline adds every gateway's saved histogram into one 24-hour view.
func ClusterTimeline(ctx context.Context, st store.Store, now time.Time) (tier, back []Point, err error) {
	tier = blank(now)
	back = blank(now)
	if st == nil {
		return tier, back, nil
	}
	kvs, err := st.List(ctx, "hist.")
	if err != nil {
		return tier, back, err
	}
	for _, kv := range kvs {
		var doc saved
		if json.Unmarshal(kv.Value, &doc) != nil {
			continue
		}
		add(tier, doc.Tier)
		add(back, doc.Back)
	}
	return tier, back, nil
}

func blank(now time.Time) []Point {
	end := bucketStart(now)
	out := make([]Point, slots)
	for i := 0; i < slots; i++ {
		at := end.Add(time.Duration(i-slots+1) * bucket)
		out[i] = Point{At: at.Unix()}
	}
	return out
}

func add(dst []Point, cells []savedCell) {
	byAt := make(map[int64]*Point, len(dst))
	for i := range dst {
		byAt[dst[i].At] = &dst[i]
	}
	for _, c := range cells {
		p := byAt[c.At]
		if p == nil {
			continue
		}
		p.OK += c.OK
		p.Fail += c.Fail
		p.Bytes += c.Bytes
		p.Migrate += c.Migrate
		p.MigrateBytes += c.MigrateBytes
		p.MigrateFail += c.MigrateFail
		p.MigrateFailBytes += c.MigrateFailBytes
		p.Recall += c.Recall
		p.RecallBytes += c.RecallBytes
		p.RecallFail += c.RecallFail
		p.RecallFailBytes += c.RecallFailBytes
		p.Full += c.Full
		p.Incr += c.Incr
		p.Merge += c.Merge
	}
}
