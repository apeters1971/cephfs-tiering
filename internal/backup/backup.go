// Package backup schedules one HPACK archive per directory at a configured
// depth. The SquashFS image stays in archive_dir. ZIP volumes go to CTA
// through an XRootD prefix. Incrementals always reference the current full
// archive in archive_dir, so a later run can continue on any gateway that
// can read that directory. When an incremental's uncompressed bytes exceed
// the configured fraction of that full, hmerge replaces it with a new full.
package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"cephfs-tiering/internal/fsys"
)

// State is the KV record for one backup tree. Owner is the gateway that last
// claimed it. The next run is hashed across the gateways that are live, and
// the previous full and incremental stay in archive_dir.
type State struct {
	Path           string `json:"path"`
	Owner          string `json:"owner"`
	BusyUntil      int64  `json:"busy_until,omitempty"`
	Base           string `json:"base,omitempty"`
	BaseBytes      int64  `json:"base_bytes,omitempty"`
	BaseCompressed int64  `json:"base_compressed,omitempty"`
	Incr           string `json:"incr,omitempty"`
	IncrBytes      int64  `json:"incr_bytes,omitempty"`
	IncrCompressed int64  `json:"incr_compressed,omitempty"`
	// TreeBytes is ceph.dir.rbytes of the source directory.
	TreeBytes    int64 `json:"tree_bytes,omitempty"`
	PendingMerge bool  `json:"pending_merge,omitempty"`
	NextRun      int64 `json:"next_run,omitempty"`
}

// Key is the KV name for a tree's relative path.
func Key(rel string) string {
	sum := sha256.Sum256([]byte(filepath.ToSlash(filepath.Clean(rel))))
	return "bk." + hex.EncodeToString(sum[:])
}

// Trees lists directories exactly level components below mount.
// A level of 4 on a mount that holds cern/home/a/<user> is one tree per user.
// <mount>/.tiering is skipped, and so is any directory that contains
// .nobackup. HPACK skips that directory too.
func Trees(fs fsys.Ops, mount string, level int) ([]string, error) {
	if level < 1 {
		return nil, fmt.Errorf("backup level %d is below 1", level)
	}
	mount = filepath.Clean(mount)
	var out []string
	var walk func(dir string, depth int) error
	walk = func(dir string, depth int) error {
		if depth == level {
			out = append(out, dir)
			return nil
		}
		names, err := fs.ListDir(dir)
		if err != nil {
			return err
		}
		sort.Strings(names)
		for _, name := range names {
			if name == ".tiering" || name == ".nobackup" {
				continue
			}
			next := filepath.Join(dir, name)
			info, err := fs.Stat(next)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if !info.Mode.IsDir() {
				continue
			}
			if _, err := fs.Stat(filepath.Join(next, ".nobackup")); err == nil {
				continue
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if err := walk(next, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(mount, 0); err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// Assignee is the gateway that should run this tree on this pass. The
// relative path is hashed across the sorted live ids. The choice is made
// again from whoever is live, because the SquashFS image stays in archive_dir.
func Assignee(rel string, live []string) string {
	ids := append([]string(nil), live...)
	sort.Strings(ids)
	if len(ids) == 0 {
		return ""
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(filepath.ToSlash(filepath.Clean(rel))))
	return ids[h.Sum64()%uint64(len(ids))]
}

// Due reports that this tree should run now. NextRun is zero until the first
// attempt, and a failed attempt sets it a few minutes ahead. A merge that
// still has to run keeps NextRun at zero so the next pass resumes it.
func Due(st State, now time.Time) bool {
	return st.NextRun <= now.UnixNano()
}

// NeedsMerge reports that the incremental payload is larger than ratio times
// the full it was based on. Ratio is a fraction, so 0.5 means half the full.
func NeedsMerge(incrBytes, baseBytes int64, ratio float64) bool {
	if ratio <= 0 || baseBytes <= 0 || incrBytes <= 0 {
		return false
	}
	return float64(incrBytes) > ratio*float64(baseBytes)
}

// Rel is the tree path relative to mount, with slashes.
func Rel(mount, tree string) (string, error) {
	rel, err := filepath.Rel(filepath.Clean(mount), filepath.Clean(tree))
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%s is outside %s", tree, mount)
	}
	return filepath.ToSlash(rel), nil
}

// TreeZip appends the relative tree to the CTA prefix so each user has a
// distinct ZIP location. root://host//tape/hpack and cern/home/a/alice become
// root://host//tape/hpack/cern/home/a/alice.
func TreeZip(root, rel string) string {
	root = strings.TrimRight(root, "/")
	rel = strings.Trim(filepath.ToSlash(rel), "/")
	if rel == "" || rel == "." {
		return root
	}
	return root + "/" + rel
}

// ArchiveName is the HPACK archive directory name. The kind prefix keeps a
// full, an incremental, and a merge from colliding in the same second.
func ArchiveName(kind string, now time.Time) string {
	return kind + "-" + now.UTC().Format("2006-01-02_15-04-05")
}

// Interrupted lists archive directories left by a failed or killed hpack or
// hmerge. base and incr are the names recorded for the current images and are
// kept. Any other full-, incr-, or merge- directory in dir is unfinished:
// a completed run is recorded before its directory is kept.
func Interrupted(dir, base, incr string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || name == base || name == incr || !archiveDir(name) {
			continue
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

func archiveDir(name string) bool {
	kind, rest, ok := strings.Cut(name, "-")
	if !ok || (kind != "full" && kind != "incr" && kind != "merge") {
		return false
	}
	t, err := time.Parse("2006-01-02_15-04-05", rest)
	return err == nil && t.Format("2006-01-02_15-04-05") == rest
}

// Request is one tree's HPACK invocation.
type Request struct {
	Bin        string
	MergeBin   string
	Source     string
	Prefix     string
	Zip        string
	MinSize    int64
	VolumeSize string
	Ratio      float64
	Now        time.Time
	// Token is passed as --authz to hpack and hmerge. Empty omits the flag.
	Token string
}

// Runner starts hpack or hmerge. Argv[0] is the binary.
type Runner interface {
	Run(ctx context.Context, argv []string) error
}

// MarkNoBackup creates dir and an empty .nobackup file at its top level.
// HPACK then skips that directory when a walk reaches it.
func MarkNoBackup(dir string) error {
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, ".nobackup"), os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	return f.Close()
}

// Execute runs the next full, incremental, or merge for st and returns the
// updated record plus local archive names that are no longer referenced.
// The caller persists the record before deleting those directories.
func Execute(ctx context.Context, run Runner, st State, req Request) (State, []string, error) {
	if err := os.MkdirAll(req.Prefix, 0o755); err != nil {
		return st, nil, err
	}
	switch {
	case st.PendingMerge && st.Base != "" && st.Incr != "":
		return merge(ctx, run, st, req)
	case st.Base == "":
		return full(ctx, run, st, req)
	default:
		return incremental(ctx, run, st, req)
	}
}

func full(ctx context.Context, run Runner, st State, req Request) (State, []string, error) {
	name := ArchiveName("full", req.Now)
	if err := run.Run(ctx, hpack(req, name, "")); err != nil {
		return st, nil, err
	}
	sz, err := ArchiveSizes(filepath.Join(req.Prefix, name, "archive.json"))
	if err != nil {
		return st, nil, err
	}
	st.Base = name
	st.BaseBytes = sz.Uncompressed
	st.BaseCompressed = recordedCompressed(sz)
	st.Incr = ""
	st.IncrBytes = 0
	st.IncrCompressed = 0
	st.PendingMerge = false
	return st, nil, nil
}

func incremental(ctx context.Context, run Runner, st State, req Request) (State, []string, error) {
	name := ArchiveName("incr", req.Now)
	if err := run.Run(ctx, hpack(req, name, st.Base)); err != nil {
		return st, nil, err
	}
	sz, err := ArchiveSizes(filepath.Join(req.Prefix, name, "archive.json"))
	if err != nil {
		return st, nil, err
	}
	prev := st.Incr
	st.Incr = name
	st.IncrBytes = sz.Uncompressed
	st.IncrCompressed = recordedCompressed(sz)
	if NeedsMerge(sz.Uncompressed, st.BaseBytes, req.Ratio) {
		st.PendingMerge = true
		return st, nil, nil
	}
	var drop []string
	if prev != "" && prev != name {
		drop = []string{prev}
	}
	return st, drop, nil
}

func merge(ctx context.Context, run Runner, st State, req Request) (State, []string, error) {
	name := ArchiveName("merge", req.Now)
	if err := run.Run(ctx, hmerge(req, st.Base, st.Incr, name)); err != nil {
		return st, nil, err
	}
	sz, err := ArchiveSizes(filepath.Join(req.Prefix, name, "archive.json"))
	if err != nil {
		return st, nil, err
	}
	drop := []string{st.Base, st.Incr}
	uncompressed := sz.Uncompressed
	compressed := recordedCompressed(sz)
	if !sz.HasUncompressed {
		uncompressed = positive(st.BaseBytes) + positive(st.IncrBytes)
	}
	if !sz.HasCompressed {
		compressed = positive(st.BaseCompressed) + positive(st.IncrCompressed)
	}
	st.Base = name
	st.BaseBytes = uncompressed
	st.BaseCompressed = compressed
	st.Incr = ""
	st.IncrBytes = 0
	st.IncrCompressed = 0
	st.PendingMerge = false
	return st, drop, nil
}

func hpack(req Request, name, ref string) []string {
	argv := []string{req.Bin, req.Source, req.Prefix, name, "-f", "-j", "--zip-prefix=" + req.Zip}
	if req.MinSize > 0 {
		argv = append(argv, "--min-size="+strconv.FormatInt(req.MinSize, 10))
	}
	if req.VolumeSize != "" {
		argv = append(argv, "--volume-size="+req.VolumeSize)
	}
	if ref != "" {
		argv = append(argv, "--ref", req.Prefix, ref)
	}
	return appendAuthz(argv, req.Token)
}

func hmerge(req Request, base, incr, out string) []string {
	argv := []string{
		req.MergeBin, req.Prefix, base, req.Prefix, incr, req.Prefix, out,
		"-f", "--zip-prefix=" + req.Zip,
	}
	return appendAuthz(argv, req.Token)
}

// appendAuthz adds hpack's --authz flag. The token stays one argument, so it
// is not split by the shell, and an empty token leaves the command unchanged.
func appendAuthz(argv []string, token string) []string {
	token = strings.TrimSpace(token)
	if token == "" {
		return argv
	}
	return append(argv, "--authz="+token)
}

// Sizes is the payload accounting hpack writes into archive.json.
// Uncompressed is the ZIP payload before compression. Compressed is the
// stored ZIP size. Either field may be absent; hmerge does not write them.
type Sizes struct {
	Uncompressed    int64
	Compressed      int64
	HasUncompressed bool
	HasCompressed   bool
}

// ArchiveSizes reads sizes.uncompressed_bytes and sizes.compressed_bytes.
func ArchiveSizes(path string) (Sizes, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Sizes{}, err
	}
	var doc struct {
		Sizes struct {
			Uncompressed *int64 `json:"uncompressed_bytes"`
			Compressed   *int64 `json:"compressed_bytes"`
		} `json:"sizes"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return Sizes{}, fmt.Errorf("%s: %w", path, err)
	}
	var sz Sizes
	if doc.Sizes.Uncompressed != nil {
		sz.Uncompressed = *doc.Sizes.Uncompressed
		sz.HasUncompressed = true
	}
	if doc.Sizes.Compressed != nil {
		sz.Compressed = *doc.Sizes.Compressed
		sz.HasCompressed = true
	}
	return sz, nil
}

// recordedCompressed returns the stored size, or -1 when archive.json was
// read and did not name one. Zero would be read again on the next pass.
func recordedCompressed(sz Sizes) int64 {
	if !sz.HasCompressed {
		return -1
	}
	if sz.Compressed > 0 {
		return sz.Compressed
	}
	return -1
}

func positive(n int64) int64 {
	if n > 0 {
		return n
	}
	return 0
}
