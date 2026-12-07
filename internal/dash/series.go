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
	At    int64 `json:"at"`
	OK    int   `json:"ok"`
	Fail  int   `json:"fail"`
	Bytes int64 `json:"bytes"`
	Full  int   `json:"full,omitempty"`
	Incr  int   `json:"incr,omitempty"`
	Merge int   `json:"merge,omitempty"`
}

type cell struct {
	at    int64
	ok    int
	fail  int
	bytes int64
	full  int
	incr  int
	merge int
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
	raw, _, err := st.Get(ctx, histKey(node))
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

// NoteTier records one finished migration and publishes the gateway's timeline.
func (s *Series) NoteTier(ok bool, bytes int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.tier[index(time.Now())]
	stamp(c)
	if ok {
		c.ok++
		c.bytes += bytes
	} else {
		c.fail++
	}
	s.publish()
}

// NoteBackup records one finished archive and publishes the gateway's timeline.
// kind is full, incremental, or merge.
func (s *Series) NoteBackup(kind string, bytes int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.back[index(time.Now())]
	stamp(c)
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
	At    int64 `json:"at"`
	OK    int   `json:"ok"`
	Fail  int   `json:"fail"`
	Bytes int64 `json:"bytes"`
	Full  int   `json:"full,omitempty"`
	Incr  int   `json:"incr,omitempty"`
	Merge int   `json:"merge,omitempty"`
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
		out[idx] = cell{at: c.At, ok: c.OK, fail: c.Fail, bytes: c.Bytes, full: c.Full, incr: c.Incr, merge: c.Merge}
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
		p.Full += c.Full
		p.Incr += c.Incr
		p.Merge += c.Merge
	}
}
