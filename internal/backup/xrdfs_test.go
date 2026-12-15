package backup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSplitRootKeepsTheDoubleSlashPath(t *testing.T) {
	host, path, err := splitRoot("root://eos.example.org//eos/meta/a/alice")
	if err != nil {
		t.Fatal(err)
	}
	if host != "root://eos.example.org" || path != "/eos/meta/a/alice" {
		t.Fatalf("host %s path %s", host, path)
	}
	host, path, err = splitRoot("root://eos.example.org:1094//eos/tape/hpack/a/alice/")
	if err != nil {
		t.Fatal(err)
	}
	if host != "root://eos.example.org:1094" || path != "/eos/tape/hpack/a/alice/" {
		t.Fatalf("host %s path %s", host, path)
	}
}

func TestParseStatReadsSizeAndDirectory(t *testing.T) {
	st, ok := parseStat("Path:   /eos/a/archive.0.zip\nSize:   5368709120\nFlags:  16 (IsReadable)\n")
	if !ok || st.Size != 5368709120 || st.IsDir {
		t.Fatalf("%+v %v", st, ok)
	}
	st, ok = parseStat("Size:   4096\nFlags:  19 (IsDir|IsReadable)\n")
	if !ok || !st.IsDir {
		t.Fatalf("%+v", st)
	}
}

func TestZipProgressCountsTheNewVolumes(t *testing.T) {
	x := Xrdfs{Bin: xrdfsScript(t, zipScript())}
	got, err := ZipProgress(context.Background(), x, "root://eos.example.org//eos/tape/a/alice", "full-2026-12-07_12-00-00", "")
	if err != nil {
		t.Fatal(err)
	}
	if got != "2 ZIP files · 10 GiB" {
		t.Fatal(got)
	}
}

func TestRemoveTreeDeletesOnlyTheLeftover(t *testing.T) {
	log := filepath.Join(t.TempDir(), "ops")
	x := Xrdfs{Bin: xrdfsScript(t, removeScript(log))}
	root := "root://eos.example.org//eos/meta/a/alice"
	names, err := x.List(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if !Leftover(name, map[string]bool{"full-2026-12-07_12-00-00": true}) {
			continue
		}
		if _, err := x.RemoveTree(context.Background(), JoinRoot(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	body, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	if !strings.Contains(text, "rm /eos/meta/a/alice/full-2026-12-08_12-00-00/archive.0.zip") || !strings.Contains(text, "rmdir /eos/meta/a/alice/full-2026-12-08_12-00-00") {
		t.Fatal(text)
	}
	if strings.Contains(text, "rm /eos/meta/a/alice/full-2026-12-07_12-00-00") || strings.Contains(text, "rmdir /eos/meta/a/alice/full-2026-12-07_12-00-00") {
		t.Fatal(text)
	}
}

func xrdfsScript(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "xrdfs")
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func zipScript() string {
	return `#!/bin/sh
op=$2
path=$3
case "$op" in
ls)
  case "$path" in
  */a/alice)
    echo "$path/full-2026-12-07_12-00-00"
    echo "$path/full-2026-12-11_15-00-00"
    ;;
  */full-2026-12-11_15-00-00)
    echo "$path/archive.0.zip"
    echo "$path/archive.1.zip"
    echo "$path/archive.json"
    ;;
  esac
  ;;
stat)
  printf 'Size:   5368709120\nFlags:  16 (IsReadable)\n'
  ;;
esac
`
}

func removeScript(log string) string {
	return `#!/bin/sh
op=$2
path=$3
echo "$op $path" >> "` + log + `"
case "$op" in
ls)
  case "$path" in
  */a/alice)
    echo "$path/full-2026-12-07_12-00-00"
    echo "$path/full-2026-12-08_12-00-00"
    ;;
  */full-2026-12-08_12-00-00)
    echo "$path/archive.0.zip"
    ;;
  esac
  ;;
stat)
  case "$path" in
  *.zip)
    printf 'Size:   1048576\nFlags:  16 (IsReadable)\n'
    ;;
  *)
    printf 'Size:   4096\nFlags:  19 (IsDir|IsReadable)\n'
    ;;
  esac
  ;;
esac
exit 0
`
}
