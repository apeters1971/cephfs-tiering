// Package policy decides which files may leave the hot tier.
//
// A hot extension always stays. A non-empty cold list is an allow-list.
// MinBytes is a floor; zero means the caller already applied one.
// When either age is set, the file must be at least that old on one of the
// enabled clocks. When both ages are zero, the name and the size are enough.
package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
)

// Meta is the file attributes a rule looks at.
type Meta struct {
	Name   string
	Size   int64
	Access time.Time
	Modify time.Time
}

// Set is one collection of rules, already resolved for realtime or offline.
type Set struct {
	Hot       []string
	Cold      []string
	MinBytes  int64
	AccessAge time.Duration
	ModifyAge time.Duration
	// Reconcile is recorded in the scan stamp so turning it on walks the tree again.
	Reconcile bool
}

// Match reports whether this file should be queued for migration.
func (s Set) Match(m Meta, now time.Time) bool {
	if hasExt(m.Name, s.Hot) {
		return false
	}
	if len(s.Cold) > 0 && !hasExt(m.Name, s.Cold) {
		return false
	}
	if s.MinBytes > 0 && m.Size < s.MinBytes {
		return false
	}
	if s.AccessAge <= 0 && s.ModifyAge <= 0 {
		return true
	}
	if s.AccessAge > 0 && !m.Access.IsZero() && now.Sub(m.Access) >= s.AccessAge {
		return true
	}
	if s.ModifyAge > 0 && !m.Modify.IsZero() && now.Sub(m.Modify) >= s.ModifyAge {
		return true
	}
	return false
}

// Stamp identifies the rules that produced a scan cursor.
// A cursor is reused only when the stamp still matches, so a policy edit
// or a fullness change walks the tree again.
func (s Set) Stamp(full bool) string {
	buf, _ := json.Marshal(struct {
		Hot       []string `json:"hot"`
		Cold      []string `json:"cold"`
		Min       int64    `json:"min"`
		Access    int64    `json:"access"`
		Modify    int64    `json:"modify"`
		Full      bool     `json:"full"`
		Reconcile bool     `json:"reconcile"`
	}{s.Hot, s.Cold, s.MinBytes, int64(s.AccessAge), int64(s.ModifyAge), full, s.Reconcile})
	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:8])
}

// Full reports whether used space has reached percent.
// A non-positive percent disables the trigger. percent is in 0..100.
func Full(total, avail uint64, percent float64) bool {
	if percent <= 0 || total == 0 || avail > total {
		return false
	}
	used := total - avail
	return float64(used)/float64(total)*100 >= percent
}

// Correct reports the move that puts a file on the tier the policy describes.
// onCold is true when the file's layout pool is the cold pool.
// A promotion is withheld while the volume is over the fullness threshold,
// and when the hot pool is not configured. A file already on the wanted
// tier produces ok false.
func Correct(wantCold, onCold, full, allowPromote bool) (toHot bool, ok bool) {
	if wantCold && !onCold {
		return false, true
	}
	if !wantCold && onCold && !full && allowPromote {
		return true, true
	}
	return false, false
}

func hasExt(name string, exts []string) bool {
	base := strings.ToLower(name)
	for _, ext := range exts {
		ext = strings.ToLower(strings.TrimSpace(ext))
		if ext == "" {
			continue
		}
		if !strings.HasPrefix(ext, ".") {
			ext = "." + ext
		}
		if strings.HasSuffix(base, ext) {
			return true
		}
	}
	return false
}
