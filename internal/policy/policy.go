// Package policy decides which files may leave the hot tier.
//
// A hot extension always stays. A non-empty cold list is an allow-list.
// Prefixes select subtrees of each CephFS mount. An empty list, or "/",
// is the whole mount. MinBytes is a floor; zero means the caller already
// applied one. When either age is set, the file must be at least that old
// on one of the enabled clocks. When both ages are zero, the name and the
// size are enough.
package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"time"
)

// MaxPrefix is the longest subtree a rule may name, in bytes.
// The close probe keeps 256 bytes of path, so a longer prefix would
// never see a file close.
const MaxPrefix = 256

// Meta is the file attributes a rule looks at.
// Path is relative to the CephFS mount, using slashes. Empty is the mount root.
type Meta struct {
	Name   string
	Path   string
	Size   int64
	Access time.Time
	Modify time.Time
}

// Set is one collection of rules, already resolved for realtime or offline.
// An empty Prefixes list is the whole mount, the same as "/".
type Set struct {
	Hot       []string
	Cold      []string
	Prefixes  []string
	MinBytes  int64
	AccessAge time.Duration
	ModifyAge time.Duration
	// Reconcile is recorded in the scan stamp so turning it on walks the tree again.
	Reconcile bool
}

// Match reports whether this file should be queued for migration.
func (s Set) Match(m Meta, now time.Time) bool {
	if !covers(m.Path, s.Prefixes) {
		return false
	}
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
		Prefixes  []string `json:"prefixes"`
		Min       int64    `json:"min"`
		Access    int64    `json:"access"`
		Modify    int64    `json:"modify"`
		Full      bool     `json:"full"`
		Reconcile bool     `json:"reconcile"`
	}{s.Hot, s.Cold, s.Prefixes, s.MinBytes, int64(s.AccessAge), int64(s.ModifyAge), full, s.Reconcile})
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

// Prefixes normalizes subtree names. An empty result is the whole mount.
// "/" and "" are that default. A prefix is relative to each CephFS mount.
func Prefixes(in []string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	root := false
	for _, p := range in {
		c, err := normalizePrefix(p)
		if err != nil {
			return nil, err
		}
		if c == "" {
			root = true
			continue
		}
		if seen[c] {
			continue
		}
		seen[c] = true
		out = append(out, c)
	}
	if root {
		return nil, nil
	}
	return out, nil
}

func normalizePrefix(p string) (string, error) {
	p = strings.TrimSpace(p)
	if strings.ContainsRune(p, 0) {
		return "", fmt.Errorf("policy prefix contains a NUL")
	}
	if len(p) > MaxPrefix {
		return "", fmt.Errorf("policy prefix is %d bytes, the limit is %d", len(p), MaxPrefix)
	}
	p = strings.ReplaceAll(p, "\\", "/")
	if p == "" || p == "/" || p == "." {
		return "", nil
	}
	p = strings.Trim(p, "/")
	if p == "" {
		return "", nil
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == "/" {
		return "", nil
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("policy prefix %q leaves the mount", p)
	}
	if len(cleaned) > MaxPrefix {
		return "", fmt.Errorf("policy prefix is %d bytes, the limit is %d", len(cleaned), MaxPrefix)
	}
	return cleaned, nil
}

// covers reports whether rel, relative to the mount, sits in one prefix.
// An empty prefix list is the whole mount.
func covers(rel string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return true
	}
	rel = strings.Trim(path.Clean("/"+strings.ReplaceAll(rel, "\\", "/")), "/")
	for _, p := range prefixes {
		c, err := normalizePrefix(p)
		if err != nil {
			continue
		}
		if c == "" || rel == c || strings.HasPrefix(rel, c+"/") {
			return true
		}
	}
	return false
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
