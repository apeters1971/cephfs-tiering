// Package backup schedules one HPACK archive per directory at a configured
// depth. The SquashFS image stays in archive_dir, a local directory or a
// root:// or s3:// prefix. A URI is passed to hpack and hmerge with --remote.
// ZIP volumes go to CTA through an XRootD prefix. Incrementals always
// reference the current full archive in archive_dir, so a later run can
// continue on any gateway that can read that location. A tree keeps the
// configured number of those incrementals. When an incremental's SquashFS
// image plus its ZIP payload exceeds the configured fraction of that full,
// hmerge replaces the full and the incremental is not retained. An older
// full stays while a retained incremental still names it.
package backup

import (
	"bytes"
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

// Snap is one retained archive. Ref is the full an incremental was taken
// against. A full snapshot leaves Ref empty.
type Snap struct {
	Name       string `json:"name"`
	Ref        string `json:"ref,omitempty"`
	Bytes      int64  `json:"bytes,omitempty"`
	Compressed int64  `json:"compressed,omitempty"`
	Image      int64  `json:"image,omitempty"`
	Files      int64  `json:"files,omitempty"`
	Squash     int64  `json:"squash,omitempty"`
	ZipFiles   int64  `json:"zip_files,omitempty"`
}

// State is the KV record for one backup tree. Owner is the gateway that last
// claimed it. The next run is hashed across the gateways that are live.
// Incrs is the retained incrementals, oldest first. Gens are earlier fulls
// that one of those incrementals still names.
type State struct {
	Path      string `json:"path"`
	Owner     string `json:"owner"`
	BusyUntil int64  `json:"busy_until,omitempty"`
	// Started is the unix nano time of the current attempt. Progress is the
	// latest status line from hpack or hmerge while that attempt is running.
	Started        int64  `json:"started,omitempty"`
	Progress       string `json:"progress,omitempty"`
	Base           string `json:"base,omitempty"`
	BaseBytes      int64  `json:"base_bytes,omitempty"`
	BaseCompressed int64  `json:"base_compressed,omitempty"`
	Incr           string `json:"incr,omitempty"`
	IncrBytes      int64  `json:"incr_bytes,omitempty"`
	IncrCompressed int64  `json:"incr_compressed,omitempty"`
	// BaseImage and IncrImage are the bytes of archive.sqsh (or namespace.sqsh).
	// Files below min_size are inlined there and add nothing to the ZIP payload.
	BaseImage int64 `json:"base_image,omitempty"`
	IncrImage int64 `json:"incr_image,omitempty"`
	// TreeBytes is ceph.dir.rbytes of the source directory.
	TreeBytes int64 `json:"tree_bytes,omitempty"`
	// File counts from archive.json. Files is total_regular. Squash is
	// files.inlined (stored in the SquashFS image). ZipFiles is
	// files.truncated (payload copied into ZIP). -1 means the field was
	// absent. The incremental fields describe the current incremental only.
	BaseFiles    int64 `json:"base_files,omitempty"`
	BaseSquash   int64 `json:"base_squash,omitempty"`
	BaseZipFiles int64 `json:"base_zip_files,omitempty"`
	IncrFiles    int64 `json:"incr_files,omitempty"`
	IncrSquash   int64 `json:"incr_squash,omitempty"`
	IncrZipFiles int64 `json:"incr_zip_files,omitempty"`
	PendingMerge bool  `json:"pending_merge,omitempty"`
	NextRun      int64 `json:"next_run,omitempty"`
	// LastError is the latest failed attempt. A later success clears it.
	// FailedAt is the unix nano time of that attempt.
	LastError string `json:"last_error,omitempty"`
	FailedAt  int64  `json:"failed_at,omitempty"`
	Incrs     []Snap `json:"incrs,omitempty"`
	Gens      []Snap `json:"gens,omitempty"`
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

// NeedsMerge reports that the incremental size is larger than ratio times
// the full it was based on. Ratio is a fraction, so 0.5 means half the full.
// Both sizes are the SquashFS image plus the uncompressed ZIP payload.
// The default ratio is 0.2, a fifth of the full.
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

// Remote reports an archive prefix hpack stores with --remote.
// root:// and s3:// are staged locally and uploaded; a filesystem path is not.
func Remote(dir string) bool {
	dir = strings.TrimSpace(dir)
	return strings.HasPrefix(dir, "root://") || strings.HasPrefix(dir, "s3://")
}

// TreePrefix is the archive prefix for one tree. A remote archive_dir keeps
// its URI, including the double slash in root://, and the relative path is
// appended. A local directory is joined as a filesystem path.
func TreePrefix(dir, rel string) string {
	rel = strings.Trim(filepath.ToSlash(rel), "/")
	if Remote(dir) {
		dir = strings.TrimRight(strings.TrimSpace(dir), "/")
		if rel == "" || rel == "." {
			return dir
		}
		return dir + "/" + rel
	}
	if rel == "" || rel == "." {
		return filepath.Clean(dir)
	}
	return filepath.Join(dir, filepath.FromSlash(rel))
}

// ArchiveName is the HPACK archive directory name. The kind prefix keeps a
// full, an incremental, and a merge from colliding in the same second.
func ArchiveName(kind string, now time.Time) string {
	return kind + "-" + now.UTC().Format("2006-01-02_15-04-05")
}

// Interrupted lists archive directories left by a failed or killed hpack or
// hmerge. keep is the set of archive names the record still references.
// Any other full-, incr-, or merge- directory in dir is unfinished:
// a completed run is recorded before its directory is kept. A remote prefix
// has no local directory to scan.
func Interrupted(dir string, keep map[string]bool) ([]string, error) {
	if Remote(dir) {
		return nil, nil
	}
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
		if !e.IsDir() || keep[name] || !archiveDir(name) {
			continue
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

func archiveDir(name string) bool {
	_, ok := archiveWhen(name)
	return ok
}

// Leftover reports an archive directory the record does not still reference.
func Leftover(name string, keep map[string]bool) bool {
	return archiveDir(name) && !keep[name]
}

// Names is every archive directory this record still needs.
func Names(st State) map[string]bool {
	keep := map[string]bool{}
	if st.Base != "" {
		keep[st.Base] = true
	}
	if st.Incr != "" {
		keep[st.Incr] = true
	}
	for _, s := range st.Incrs {
		if s.Name != "" {
			keep[s.Name] = true
		}
	}
	for _, s := range st.Gens {
		if s.Name != "" {
			keep[s.Name] = true
		}
	}
	return keep
}

// When is the UTC time encoded in an archive directory name.
func When(name string) (time.Time, bool) {
	return archiveWhen(name)
}

func archiveWhen(name string) (time.Time, bool) {
	kind, rest, ok := strings.Cut(name, "-")
	if !ok || (kind != "full" && kind != "incr" && kind != "merge") {
		return time.Time{}, false
	}
	t, err := time.Parse("2006-01-02_15-04-05", rest)
	if err != nil || t.Format("2006-01-02_15-04-05") != rest {
		return time.Time{}, false
	}
	return t, true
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
	// Keep is how many incrementals a tree retains. Zero means 30.
	Keep int
	Now  time.Time
	// Token is passed as --authz to hpack and hmerge. Empty omits the flag.
	Token string
	// Remote asks hpack and hmerge to stage the SquashFS image and upload it
	// to Prefix. Set when Prefix is a root:// or s3:// URI.
	Remote bool
	// OnProgress receives the latest status line from hpack or hmerge.
	// It can be called often. Nil discards the lines.
	OnProgress func(string)
}

// Runner starts hpack or hmerge. Argv[0] is the binary.
type Runner interface {
	Run(ctx context.Context, argv []string) ([]byte, error)
}

// MarkNoBackup creates dir and an empty .nobackup file at its top level.
// HPACK then skips that directory when a walk reaches it. A remote prefix
// is not a local directory, so there is nothing to mark.
func MarkNoBackup(dir string) error {
	if dir == "" || Remote(dir) {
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
	if !req.remote() {
		if err := os.MkdirAll(req.Prefix, 0o755); err != nil {
			return st, nil, err
		}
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
	out, err := invoke(ctx, run, hpack(req, name, ""), req.OnProgress)
	if err != nil {
		return st, nil, err
	}
	sz, err := readSizes(req, name, out)
	if err != nil {
		return st, nil, err
	}
	st.Base = name
	st.BaseBytes = sz.Uncompressed
	st.BaseCompressed = recordedCompressed(sz)
	st.BaseImage = 0
	applyBaseFiles(&st, sz)
	st.Incr = ""
	st.IncrBytes = 0
	st.IncrCompressed = 0
	st.IncrImage = 0
	st.IncrFiles = 0
	st.IncrSquash = 0
	st.IncrZipFiles = 0
	st.Incrs = nil
	st.Gens = nil
	st.PendingMerge = false
	st.FailedAt = 0
	return st, nil, nil
}

func incremental(ctx context.Context, run Runner, st State, req Request) (State, []string, error) {
	name := ArchiveName("incr", req.Now)
	out, err := invoke(ctx, run, hpack(req, name, st.Base), req.OnProgress)
	if err != nil {
		return st, nil, err
	}
	sz, err := readSizes(req, name, out)
	if err != nil {
		return st, nil, err
	}
	rememberIncremental(&st)
	st.Incr = name
	st.IncrBytes = sz.Uncompressed
	st.IncrCompressed = recordedCompressed(sz)
	st.IncrImage = 0
	st.IncrFiles = recordedCount(sz.HasFiles, sz.Files)
	st.IncrSquash = recordedCount(sz.HasSquash, sz.Squash)
	st.IncrZipFiles = recordedCount(sz.HasZipFiles, sz.ZipFiles)
	if n, ok := LocalImage(req.Prefix, name); ok {
		st.IncrImage = n
	}
	if NeedsMerge(IncrementalSize(st), FullSize(st), req.Ratio) {
		st.PendingMerge = true
		return st, nil, nil
	}
	return st, nil, nil
}

func merge(ctx context.Context, run Runner, st State, req Request) (State, []string, error) {
	name := ArchiveName("merge", req.Now)
	out, err := invoke(ctx, run, hmerge(req, st.Base, st.Incr, name), req.OnProgress)
	if err != nil {
		return st, nil, err
	}
	sz, err := readSizes(req, name, out)
	if err != nil {
		return st, nil, err
	}
	oldBase, fat := st.Base, st.Incr
	old := Snap{
		Name: oldBase, Bytes: st.BaseBytes, Compressed: st.BaseCompressed, Image: st.BaseImage,
		Files: st.BaseFiles, Squash: st.BaseSquash, ZipFiles: st.BaseZipFiles,
	}
	uncompressed := sz.Uncompressed
	compressed := recordedCompressed(sz)
	if !sz.HasUncompressed {
		uncompressed = positive(st.BaseBytes) + positive(st.IncrBytes)
	}
	if !sz.HasCompressed {
		compressed = positive(st.BaseCompressed) + positive(st.IncrCompressed)
	}
	files := recordedCount(sz.HasFiles, sz.Files)
	squash := recordedCount(sz.HasSquash, sz.Squash)
	zipFiles := recordedCount(sz.HasZipFiles, sz.ZipFiles)
	if !sz.HasFiles {
		files = sumCounts(st.BaseFiles, st.IncrFiles)
	}
	if !sz.HasSquash {
		squash = sumCounts(st.BaseSquash, st.IncrSquash)
	}
	if !sz.HasZipFiles {
		zipFiles = sumCounts(st.BaseZipFiles, st.IncrZipFiles)
	}
	st.Base = name
	st.BaseBytes = uncompressed
	st.BaseCompressed = compressed
	st.BaseImage = 0
	st.BaseFiles = files
	st.BaseSquash = squash
	st.BaseZipFiles = zipFiles
	st.Incr = ""
	st.IncrBytes = 0
	st.IncrCompressed = 0
	st.IncrImage = 0
	st.IncrFiles = 0
	st.IncrSquash = 0
	st.IncrZipFiles = 0
	st.Incrs = removeSnap(st.Incrs, fat)
	st.PendingMerge = false
	st.FailedAt = 0
	var drop []string
	if referenced(st.Incrs, oldBase) && oldBase != "" {
		if snapIndex(st.Gens, oldBase) < 0 {
			st.Gens = append(st.Gens, old)
		}
	} else if oldBase != "" {
		drop = append(drop, oldBase)
	}
	if fat != "" {
		drop = append(drop, fat)
	}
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
	if req.remote() {
		argv = append(argv, "--remote")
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
	if req.remote() {
		argv = append(argv, "--remote")
	}
	return appendAuthz(argv, req.Token)
}

func (req Request) remote() bool {
	return req.Remote || Remote(req.Prefix)
}

// invoke runs argv. A runner that implements RunWatch can report status
// lines while the process is still going. Other runners run to completion.
func invoke(ctx context.Context, run Runner, argv []string, onLine func(string)) ([]byte, error) {
	type watcher interface {
		RunWatch(context.Context, []string, func(string)) ([]byte, error)
	}
	if w, ok := run.(watcher); ok {
		return w.RunWatch(ctx, argv, onLine)
	}
	return run.Run(ctx, argv)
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

// Sizes is the accounting hpack writes into archive.json.
// Uncompressed is the ZIP payload before compression. Compressed is the
// stored ZIP size. Files is total_regular. Squash is files.inlined, the
// files kept in the SquashFS image. ZipFiles is files.truncated, the files
// whose payload is in the ZIP. hmerge does not write these fields.
type Sizes struct {
	Uncompressed    int64
	Compressed      int64
	Files           int64
	Squash          int64
	ZipFiles        int64
	HasUncompressed bool
	HasCompressed   bool
	HasFiles        bool
	HasSquash       bool
	HasZipFiles     bool
}

// ArchiveSizes reads sizes.uncompressed_bytes and sizes.compressed_bytes.
func ArchiveSizes(path string) (Sizes, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Sizes{}, err
	}
	sz, err := parseSizes(b)
	if err != nil {
		return Sizes{}, fmt.Errorf("%s: %w", path, err)
	}
	return sz, nil
}

func parseSizes(b []byte) (Sizes, error) {
	var doc struct {
		Sizes struct {
			Uncompressed *int64 `json:"uncompressed_bytes"`
			Compressed   *int64 `json:"compressed_bytes"`
		} `json:"sizes"`
		Files struct {
			Total     *int64 `json:"total_regular"`
			Inlined   *int64 `json:"inlined"`
			Truncated *int64 `json:"truncated"`
		} `json:"files"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return Sizes{}, err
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
	if doc.Files.Total != nil {
		sz.Files = *doc.Files.Total
		sz.HasFiles = true
	}
	if doc.Files.Inlined != nil {
		sz.Squash = *doc.Files.Inlined
		sz.HasSquash = true
	}
	if doc.Files.Truncated != nil {
		sz.ZipFiles = *doc.Files.Truncated
		sz.HasZipFiles = true
	}
	return sz, nil
}

// readSizes prefers archive.json next to the image. hpack --remote publishes
// that file to the remote prefix and removes the local staging directory, so
// the sizes are then taken from the JSON hpack prints with -j.
func readSizes(req Request, name string, out []byte) (Sizes, error) {
	sz, err := ArchiveSizes(archiveJSON(req.Prefix, name))
	if err == nil {
		return sz, nil
	}
	if !req.remote() {
		return Sizes{}, err
	}
	if parsed, ok := sizesFromOutput(out); ok {
		return parsed, nil
	}
	return Sizes{}, nil
}

func archiveJSON(prefix, name string) string {
	if Remote(prefix) {
		return strings.TrimRight(prefix, "/") + "/" + name + "/archive.json"
	}
	return filepath.Join(prefix, name, "archive.json")
}

func sizesFromOutput(out []byte) (Sizes, bool) {
	for i := 0; i < len(out); i++ {
		if out[i] != '{' {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(out[i:]))
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			continue
		}
		sz, err := parseSizes(raw)
		if err != nil || (!sz.HasUncompressed && !sz.HasCompressed && !sz.HasFiles && !sz.HasSquash && !sz.HasZipFiles) {
			continue
		}
		return sz, true
	}
	return Sizes{}, false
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

func applyBaseFiles(st *State, sz Sizes) {
	st.BaseFiles, st.BaseSquash, st.BaseZipFiles = StoreCounts(sz)
}

// Accounting parses the size and file fields hpack writes into archive.json.
func Accounting(b []byte) (Sizes, error) {
	return parseSizes(b)
}

// StoreCounts returns the recorded file totals. A missing or zero count is -1.
func StoreCounts(sz Sizes) (files, squash, zip int64) {
	return recordedCount(sz.HasFiles, sz.Files), recordedCount(sz.HasSquash, sz.Squash), recordedCount(sz.HasZipFiles, sz.ZipFiles)
}

// recordedCount returns a positive file count, or -1 when archive.json was
// read and did not name one. Zero would be read again on the next pass.
func recordedCount(has bool, n int64) int64 {
	if has && n > 0 {
		return n
	}
	return -1
}

// sumCounts adds two recorded counts. A non-positive value was absent.
func sumCounts(a, b int64) int64 {
	n := positive(a) + positive(b)
	if n == 0 {
		return -1
	}
	return n
}

func positive(n int64) int64 {
	if n > 0 {
		return n
	}
	return 0
}

// IncrementalSize is the ZIP payload plus the SquashFS image. Files below
// min_size are stored in that image and leave the ZIP payload at zero.
func IncrementalSize(st State) int64 {
	return positive(st.IncrBytes) + positive(st.IncrImage)
}

// LocalImage is the size of the SquashFS file in a filesystem archive
// directory. A root:// or s3:// prefix has no local file.
func LocalImage(prefix, name string) (int64, bool) {
	if name == "" || Remote(prefix) {
		return 0, false
	}
	for _, file := range []string{"archive.sqsh", "namespace.sqsh"} {
		info, err := os.Stat(filepath.Join(prefix, name, file))
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 {
			continue
		}
		return info.Size(), true
	}
	return 0, false
}

// FullSize is the current full's SquashFS image plus its ZIP payload.
func FullSize(st State) int64 {
	return positive(st.BaseBytes) + positive(st.BaseImage)
}

// IncrementalTotal is the size of every retained incremental, plus a latest
// incremental that has not been added to the ring yet.
func IncrementalTotal(st State) int64 {
	if len(st.Incrs) == 0 {
		if st.Incr == "" {
			return 0
		}
		return IncrementalSize(st)
	}
	var n int64
	seen := false
	for _, s := range st.Incrs {
		n += positive(s.Bytes) + positive(s.Image)
		if s.Name == st.Incr {
			seen = true
		}
	}
	if st.Incr != "" && !seen {
		n += IncrementalSize(st)
	}
	return n
}

// StoredCompressed is the compressed ZIP bytes of every archive the record
// still keeps.
func StoredCompressed(st State) int64 {
	n := positive(st.BaseCompressed)
	for _, g := range st.Gens {
		n += positive(g.Compressed)
	}
	if len(st.Incrs) == 0 {
		return n + positive(st.IncrCompressed)
	}
	seen := false
	for _, s := range st.Incrs {
		n += positive(s.Compressed)
		if s.Name == st.Incr {
			seen = true
		}
	}
	if st.Incr != "" && !seen {
		n += positive(st.IncrCompressed)
	}
	return n
}

// Place keeps the latest incremental or marks it for a merge. keep is the
// ring length; zero means 30. A size over ratio times the full is not added
// to the ring. The returned names are archives the caller can delete after
// the record is saved. Calling Place again with the same sizes is safe.
func Place(st *State, keep int, ratio float64) []string {
	if st == nil || st.PendingMerge || st.Incr == "" || st.Base == "" {
		return nil
	}
	if keep < 1 {
		keep = 30
	}
	if NeedsMerge(IncrementalSize(*st), FullSize(*st), ratio) {
		st.Incrs = removeSnap(st.Incrs, st.Incr)
		st.PendingMerge = true
		return nil
	}
	snap := Snap{
		Name: st.Incr, Ref: st.Base,
		Bytes: st.IncrBytes, Compressed: st.IncrCompressed, Image: st.IncrImage,
		Files: st.IncrFiles, Squash: st.IncrSquash, ZipFiles: st.IncrZipFiles,
	}
	if i := snapIndex(st.Incrs, st.Incr); i >= 0 {
		st.Incrs[i] = snap
	} else {
		st.Incrs = append(st.Incrs, snap)
	}
	var drop []string
	for len(st.Incrs) > keep {
		drop = append(drop, st.Incrs[0].Name)
		st.Incrs = st.Incrs[1:]
	}
	return append(drop, releaseGens(st)...)
}

func rememberIncremental(st *State) {
	if st.Incr == "" || snapIndex(st.Incrs, st.Incr) >= 0 {
		return
	}
	st.Incrs = append(st.Incrs, Snap{
		Name: st.Incr, Ref: st.Base,
		Bytes: st.IncrBytes, Compressed: st.IncrCompressed, Image: st.IncrImage,
		Files: st.IncrFiles, Squash: st.IncrSquash, ZipFiles: st.IncrZipFiles,
	})
}

func releaseGens(st *State) []string {
	var drop []string
	var keep []Snap
	for _, g := range st.Gens {
		if g.Name != "" && referenced(st.Incrs, g.Name) {
			keep = append(keep, g)
			continue
		}
		if g.Name != "" {
			drop = append(drop, g.Name)
		}
	}
	st.Gens = keep
	return drop
}

func referenced(incrs []Snap, full string) bool {
	if full == "" {
		return false
	}
	for _, s := range incrs {
		if s.Ref == full {
			return true
		}
	}
	return false
}

func snapIndex(snaps []Snap, name string) int {
	for i, s := range snaps {
		if s.Name == name {
			return i
		}
	}
	return -1
}

func removeSnap(snaps []Snap, name string) []Snap {
	if name == "" {
		return snaps
	}
	out := snaps[:0]
	for _, s := range snaps {
		if s.Name != name {
			out = append(out, s)
		}
	}
	return out
}
