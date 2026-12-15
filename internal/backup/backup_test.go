package backup

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"cephfs-tiering/internal/fsys"
)

func TestTreesStopAtTheUsernameLevel(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{
		"/mnt", "/mnt/cern", "/mnt/cern/home",
		"/mnt/cern/home/a", "/mnt/cern/home/a/alice", "/mnt/cern/home/a/ann",
		"/mnt/cern/home/b", "/mnt/cern/home/b/bob",
		"/mnt/.tiering", "/mnt/.tiering/tmp",
	} {
		fs.Mkdir(dir)
	}
	fs.Seed("/mnt/cern/home/a/alice/file", 1, 3, []byte("x"))
	fs.Seed("/mnt/cern/home/note", 1, 4, []byte("x"))

	got, err := Trees(fs, "/mnt", 4)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"/mnt/cern/home/a/alice",
		"/mnt/cern/home/a/ann",
		"/mnt/cern/home/b/bob",
	}
	if len(got) != len(want) {
		t.Fatalf("trees %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("trees %v", got)
		}
	}
}

func TestTreesSkipADirectoryMarkedNoBackup(t *testing.T) {
	fs := fsys.NewMem()
	for _, dir := range []string{
		"/mnt", "/mnt/a", "/mnt/a/alice", "/mnt/a/images", "/mnt/b",
	} {
		fs.Mkdir(dir)
	}
	fs.Seed("/mnt/a/images/.nobackup", 1, 1, nil)
	fs.Seed("/mnt/a/alice/file", 1, 2, []byte("x"))
	got, err := Trees(fs, "/mnt", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != "/mnt/a/alice" {
		t.Fatalf("trees %v", got)
	}
}

func TestInterruptedKeepsTheRecordedImages(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{
		"full-2026-12-07_12-00-00",
		"incr-2026-12-07_13-00-00",
		"full-2026-12-08_12-00-00",
		"merge-2026-12-08_12-00-01",
	} {
		if err := os.Mkdir(filepath.Join(dir, name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "notes"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "not-an-archive"), 0o755); err != nil {
		t.Fatal(err)
	}
	got, err := Interrupted(dir, map[string]bool{
		"full-2026-12-07_12-00-00": true,
		"incr-2026-12-07_13-00-00": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "full-2026-12-08_12-00-00" || got[1] != "merge-2026-12-08_12-00-01" {
		t.Fatalf("interrupted %v", got)
	}
	if _, err := Interrupted(filepath.Join(dir, "missing"), nil); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveSizesReadsCompressedBytes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.json")
	body := []byte(`{"sizes":{"uncompressed_bytes":3500,"compressed_bytes":1000}}`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := ArchiveSizes(path)
	if err != nil {
		t.Fatal(err)
	}
	if !got.HasUncompressed || got.Uncompressed != 3500 || !got.HasCompressed || got.Compressed != 1000 {
		t.Fatalf("%+v", got)
	}
}

func TestArchiveSizesReadsSquashAndZipFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.json")
	body := []byte(`{"files":{"total_regular":1200,"inlined":800,"truncated":400},"sizes":{"uncompressed_bytes":10,"compressed_bytes":4}}`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := ArchiveSizes(path)
	if err != nil {
		t.Fatal(err)
	}
	files, squash, zip := StoreCounts(got)
	if files != 1200 || squash != 800 || zip != 400 {
		t.Fatalf("files %d squash %d zip %d", files, squash, zip)
	}
}

func TestAssigneeFollowsTheLiveSet(t *testing.T) {
	live := []string{"gw-2", "gw-1"}
	rel := "cern/home/a/alice"
	first := Assignee(rel, live)
	if first != "gw-1" && first != "gw-2" {
		t.Fatal(first)
	}
	if Assignee(rel, live) != first {
		t.Fatal("hash is not stable")
	}
	if Assignee(rel, []string{"gw-9", "gw-1", "gw-2"}) == "" {
		t.Fatal("a larger live set still has an assignee")
	}
}

func TestNeedsMergeUsesTheFullAsTheBase(t *testing.T) {
	if NeedsMerge(50, 100, 0.5) {
		t.Fatal("half the full is not over the ratio")
	}
	if !NeedsMerge(51, 100, 0.5) {
		t.Fatal("just over half should merge")
	}
	if NeedsMerge(10, 0, 0.5) {
		t.Fatal("empty full has no ratio")
	}
}

func TestExecuteFullThenIncrementalThenMerge(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	req := Request{
		Bin: "hpack", MergeBin: "hmerge",
		Source: "/mnt/cern/home/a/alice", Prefix: dir,
		Zip:     "root://eos:1094//tape/hpack/cern/home/a/alice",
		MinSize: 1 << 20, Ratio: 0.5, Now: now,
		Token: "s3cret-backup-token",
	}
	run := &script{bytes: map[string]int64{}}
	st, drop, err := Execute(context.Background(), run, State{}, req)
	if err != nil {
		t.Fatal(err)
	}
	if st.Base != "full-2026-12-07_12-00-00" || st.PendingMerge || len(drop) != 0 {
		t.Fatalf("full %+v drop %v", st, drop)
	}
	if run.argv[0][0] != "hpack" || !contains(run.argv[0], "--zip-prefix="+req.Zip) || !contains(run.argv[0], "--min-size=1048576") {
		t.Fatalf("full argv %v", run.argv[0])
	}
	run.bytes["incr-2026-12-07_12-00-00"] = 40
	st.BaseBytes = 100
	st, drop, err = Execute(context.Background(), run, st, req)
	if err != nil {
		t.Fatal(err)
	}
	if st.Incr != "incr-2026-12-07_12-00-00" || st.PendingMerge || st.Base != "full-2026-12-07_12-00-00" {
		t.Fatalf("small incr %+v", st)
	}
	if !contains(run.argv[1], "--ref") || !contains(run.argv[1], "full-2026-12-07_12-00-00") {
		t.Fatalf("incr argv %v", run.argv[1])
	}

	run.bytes["incr-2026-12-07_12-00-00"] = 80
	st.Incr = ""
	st, drop, err = Execute(context.Background(), run, st, req)
	if err != nil {
		t.Fatal(err)
	}
	if !st.PendingMerge || len(drop) != 0 {
		t.Fatalf("pending %+v drop %v", st, drop)
	}
	run.bytes["merge-2026-12-07_12-00-00"] = 180
	st, drop, err = Execute(context.Background(), run, st, req)
	if err != nil {
		t.Fatal(err)
	}
	if st.Base != "merge-2026-12-07_12-00-00" || st.Incr != "" || st.PendingMerge || st.BaseBytes != 180 {
		t.Fatalf("merged %+v", st)
	}
	if len(drop) != 2 || drop[0] != "full-2026-12-07_12-00-00" || drop[1] != "incr-2026-12-07_12-00-00" {
		t.Fatalf("drop %v", drop)
	}
	if run.argv[len(run.argv)-1][0] != "hmerge" || !contains(run.argv[len(run.argv)-1], "--zip-prefix="+req.Zip) {
		t.Fatalf("merge argv %v", run.argv[len(run.argv)-1])
	}
	for _, argv := range run.argv {
		if !contains(argv, "--authz=s3cret-backup-token") {
			t.Fatalf("missing storage token: %v", argv)
		}
	}
}

func TestMarkNoBackupWritesTheTopLevelMarker(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "backup")
	if err := MarkNoBackup(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, ".nobackup")); err != nil {
		t.Fatal(err)
	}
	if err := MarkNoBackup(root); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyTokenIsOmitted(t *testing.T) {
	dir := t.TempDir()
	req := Request{
		Bin: "hpack", MergeBin: "hmerge",
		Source: "/mnt/a", Prefix: dir, Zip: "root://eos//tape",
		Now:   time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC),
		Token: "   ",
	}
	run := &script{bytes: map[string]int64{}}
	if _, _, err := Execute(context.Background(), run, State{}, req); err != nil {
		t.Fatal(err)
	}
	for _, arg := range run.argv[0] {
		if strings.HasPrefix(arg, "--authz") {
			t.Fatalf("blank token was passed: %v", run.argv[0])
		}
	}
}

func TestCleanStatusDropsTheProgressBar(t *testing.T) {
	got := CleanStatus("\r\x1b[2KSquashfs: [\x1b[42m \x1b[0m\x1b[100m \x1b[0m] 12.5% 100/800 files  1.2 GiB / 10 GiB   ")
	want := "Squashfs: 12.5% 100/800 files 1.2 GiB / 10 GiB"
	if got != want {
		t.Fatal(got)
	}
	if CleanStatus(`{"sizes":{"uncompressed_bytes":3}}`) != "" {
		t.Fatal("json was treated as a status line")
	}
	if CleanStatus("Extracting base squashfs image...") != "Extracting base squashfs image..." {
		t.Fatal(CleanStatus("Extracting base squashfs image..."))
	}
}

func TestRunWatchReportsProgress(t *testing.T) {
	var got []string
	out, err := (Command{}).RunWatch(context.Background(), []string{
		"sh", "-c", `printf 'Squashfs: [\033[42m \033[0m] 10%%\rExtracting base squashfs image...\n{"sizes":{"uncompressed_bytes":3}}'`,
	}, func(line string) { got = append(got, line) })
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "Squashfs: 10%" || got[1] != "Extracting base squashfs image..." {
		t.Fatalf("lines %q", got)
	}
	if !bytes.Contains(out, []byte(`"uncompressed_bytes":3`)) {
		t.Fatalf("tail %s", out)
	}
}

func TestTreeZipKeepsTheUserPrefix(t *testing.T) {
	got := TreeZip("root://eos:1094//tape/hpack/", "cern/home/a/alice")
	want := "root://eos:1094//tape/hpack/cern/home/a/alice"
	if got != want {
		t.Fatal(got)
	}
}

func TestTreePrefixKeepsARemoteArchive(t *testing.T) {
	got := TreePrefix("root://eos.example.org//eos/meta/", "a/alice")
	want := "root://eos.example.org//eos/meta/a/alice"
	if got != want {
		t.Fatal(got)
	}
	local := TreePrefix("/var/lib/cephfs-tiering/backup", "a/alice")
	if local != filepath.Join("/var/lib/cephfs-tiering/backup", "a", "alice") {
		t.Fatal(local)
	}
}

func TestRemoteArchivePassesRemote(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	prefix := "root://eos.example.org//eos/meta/a/alice"
	run := &stdoutRun{body: []byte("staging\n{\"sizes\":{\"uncompressed_bytes\":40,\"compressed_bytes\":10}}\n")}
	st, drop, err := Execute(context.Background(), run, State{}, Request{
		Bin: "hpack", MergeBin: "hmerge", Source: "/data",
		Prefix: prefix, Zip: "s3://bulk-bucket/hpack/a/alice",
		VolumeSize: "10G", Remote: true, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(drop) != 0 || st.BaseBytes != 40 || st.BaseCompressed != 10 || !strings.HasPrefix(st.Base, "full-") {
		t.Fatalf("state %+v drop %v", st, drop)
	}
	argv := run.argv[0]
	if argv[1] != "/data" || argv[2] != prefix || !contains(argv, "--remote") || !contains(argv, "--zip-prefix=s3://bulk-bucket/hpack/a/alice") {
		t.Fatalf("argv %v", argv)
	}
	if contains(argv, "--remote=s3://bulk-bucket/hpack/a/alice") {
		t.Fatalf("zip prefix was folded into --remote: %v", argv)
	}

	st.PendingMerge = true
	st.Incr = "incr-2026-12-11_12-00-00"
	st.IncrBytes = 10
	_, _, err = Execute(context.Background(), run, st, Request{
		Bin: "hpack", MergeBin: "hmerge", Source: "/data",
		Prefix: prefix, Zip: "s3://bulk-bucket/hpack/a/alice",
		Remote: true, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	mergeArgv := run.argv[1]
	if mergeArgv[0] != "hmerge" || mergeArgv[1] != prefix || !contains(mergeArgv, "--remote") {
		t.Fatalf("hmerge argv %v", mergeArgv)
	}
}

type stdoutRun struct {
	body []byte
	argv [][]string
}

func (s *stdoutRun) Run(_ context.Context, argv []string) ([]byte, error) {
	s.argv = append(s.argv, append([]string(nil), argv...))
	return s.body, nil
}

type script struct {
	argv  [][]string
	bytes map[string]int64
}

func (s *script) Run(_ context.Context, argv []string) ([]byte, error) {
	s.argv = append(s.argv, append([]string(nil), argv...))
	name, dir := archiveOf(argv)
	if err := os.MkdirAll(filepath.Join(dir, name), 0o755); err != nil {
		return nil, err
	}
	n := s.bytes[name]
	if n == 0 {
		n = 100
	}
	body := []byte(`{"sizes":{"uncompressed_bytes":` + strconv.FormatInt(n, 10) + `}}`)
	return body, os.WriteFile(filepath.Join(dir, name, "archive.json"), body, 0o644)
}

func archiveOf(argv []string) (name, dir string) {
	if argv[0] == "hmerge" {
		return argv[6], argv[5]
	}
	return argv[3], argv[2]
}

func TestPlaceKeepsThirtyAndMergesALargeImage(t *testing.T) {
	st := State{Base: "full-2026-12-01_00-00-00", BaseBytes: 100, BaseImage: 100}
	for i := 0; i < 31; i++ {
		st.Incr = "incr-2026-12-01_" + strconv.Itoa(i)
		st.IncrBytes = 10
		st.IncrImage = 10
		st.PendingMerge = false
		drop := Place(&st, 30, 0.2)
		if st.PendingMerge || len(drop) > 0 && i < 30 {
			t.Fatalf("day %d pending %v drop %v", i, st.PendingMerge, drop)
		}
	}
	if len(st.Incrs) != 30 || st.Incrs[0].Name != "incr-2026-12-01_1" || st.Incrs[29].Name != "incr-2026-12-01_30" {
		t.Fatalf("ring %d %+v", len(st.Incrs), st.Incrs)
	}
	st.Incr = "incr-fat"
	st.IncrBytes = 0
	st.IncrImage = 50
	if drop := Place(&st, 30, 0.2); len(drop) != 0 || !st.PendingMerge || len(st.Incrs) != 30 {
		t.Fatalf("fat pending %v drop %v ring %d", st.PendingMerge, drop, len(st.Incrs))
	}
}

func TestMergeKeepsAFullNamedByAnOlderIncremental(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	req := Request{
		Bin: "hpack", MergeBin: "hmerge", Source: "/data", Prefix: dir,
		Zip: "root://eos:1094//tape/hpack", Ratio: 0.2, Now: now,
	}
	run := &script{bytes: map[string]int64{"merge-2026-12-15_12-00-00": 200}}
	st := State{
		Base: "full-2026-12-01_00-00-00", BaseBytes: 100,
		Incr: "incr-2026-12-15_00-00-00", IncrBytes: 80, PendingMerge: true,
		Incrs: []Snap{{Name: "incr-2026-12-14_00-00-00", Ref: "full-2026-12-01_00-00-00", Bytes: 10}},
	}
	got, drop, err := Execute(context.Background(), run, st, req)
	if err != nil {
		t.Fatal(err)
	}
	if got.Base != "merge-2026-12-15_12-00-00" || got.PendingMerge || got.Incr != "" {
		t.Fatalf("merged %+v", got)
	}
	if len(got.Gens) != 1 || got.Gens[0].Name != "full-2026-12-01_00-00-00" {
		t.Fatalf("gens %+v", got.Gens)
	}
	if len(got.Incrs) != 1 || got.Incrs[0].Name != "incr-2026-12-14_00-00-00" {
		t.Fatalf("incrs %+v", got.Incrs)
	}
	if len(drop) != 1 || drop[0] != "incr-2026-12-15_00-00-00" {
		t.Fatalf("drop %v", drop)
	}
	aged := got
	aged.Incr = "incr-2026-12-16_00-00-00"
	aged.IncrBytes = 5
	aged.BaseBytes = 200
	drop = Place(&aged, 1, 0.2)
	if len(aged.Incrs) != 1 || aged.Incrs[0].Name != "incr-2026-12-16_00-00-00" || len(aged.Gens) != 0 {
		t.Fatalf("after trim %+v", aged)
	}
	if len(drop) != 2 || drop[0] != "incr-2026-12-14_00-00-00" || drop[1] != "full-2026-12-01_00-00-00" {
		t.Fatalf("aged drop %v", drop)
	}
}

func TestLocalImageIsTheSquashfsFile(t *testing.T) {
	dir := t.TempDir()
	name := "incr-2026-12-15_12-00-00"
	archive := filepath.Join(dir, name)
	if err := os.MkdirAll(archive, 0o755); err != nil {
		t.Fatal(err)
	}
	if n, ok := LocalImage(dir, name); ok || n != 0 {
		t.Fatalf("missing image %d %v", n, ok)
	}
	body := bytes.Repeat([]byte("x"), 4096)
	if err := os.WriteFile(filepath.Join(archive, "archive.sqsh"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	n, ok := LocalImage(dir, name)
	if !ok || n != 4096 {
		t.Fatalf("image %d %v", n, ok)
	}
	if _, ok := LocalImage("root://eos.example.org//eos/meta", name); ok {
		t.Fatal("remote prefix has no local image")
	}
	st := State{Incr: name, IncrBytes: 0, IncrImage: n}
	if IncrementalSize(st) != 4096 {
		t.Fatalf("size %d", IncrementalSize(st))
	}
}

func contains(argv []string, want string) bool {
	for _, a := range argv {
		if a == want {
			return true
		}
	}
	return false
}
