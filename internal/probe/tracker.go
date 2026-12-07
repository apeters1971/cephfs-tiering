package probe

import (
	"sync"
	"time"
)

type key struct {
	dev uint64
	ino uint64
}

type slot struct {
	opens   int
	born    bool
	written bool
	path    string
	size    int64
}

// Tracker turns open and close events into "file is idle" candidates.
// onlyNew requires that this process saw the file created (or opened empty).
type Tracker struct {
	onlyNew bool
	mu      sync.Mutex
	tab     map[key]*slot
	until   time.Time
}

func NewTracker(onlyNew bool) *Tracker {
	return &Tracker{onlyNew: onlyNew, tab: make(map[key]*slot)}
}

// NoteDrop marks the probe lossy for a short interval. Migrations should pause.
func (t *Tracker) NoteDrop() {
	t.mu.Lock()
	t.until = time.Now().Add(30 * time.Second)
	t.mu.Unlock()
}

func (t *Tracker) Degraded() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return time.Now().Before(t.until)
}

func (t *Tracker) IsOpen(dev, ino uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.tab[key{dev, ino}]
	return s != nil && s.opens > 0
}

// Observe updates the open count. The second result is true when the file
// has just become a migration candidate.
func (t *Tracker) Observe(ev Event) (Candidate, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := key{ev.Dev, ev.Inode}
	s := t.tab[k]
	if s == nil {
		s = &slot{}
		t.tab[k] = s
	}
	if ev.Path != "" {
		s.path = ev.Path
	}
	if ev.Size > 0 {
		s.size = ev.Size
	}
	switch ev.Op {
	case OpOpen:
		if s.opens == 0 && (ev.Created || ev.Size == 0) {
			s.born = true
		}
		if ev.Created {
			s.born = true
		}
		s.opens++
		return Candidate{}, false
	case OpClose:
		had := s.opens > 0
		if ev.Written {
			s.written = true
		}
		if ev.Created {
			s.born = true
		}
		if s.opens > 0 {
			s.opens--
		}
		if s.opens > 0 {
			return Candidate{}, false
		}
		path, born, written, size := s.path, s.born, s.written, s.size
		delete(t.tab, k)
		if !had && !ev.Created {
			return Candidate{}, false
		}
		if path == "" {
			return Candidate{}, false
		}
		if t.onlyNew && !born {
			return Candidate{}, false
		}
		if !t.onlyNew && !written {
			return Candidate{}, false
		}
		return Candidate{Path: path, Dev: ev.Dev, Inode: ev.Inode, Size: size}, true
	default:
		return Candidate{}, false
	}
}
