// Package volume maps a path onto the CephFS mount that can rename it.
//
// Linux rename is atomic only within one mount point. A bind mount of the
// same CephFS is a different mount point, and rename returns EXDEV even
// though both paths share a device number. Letter directories in the export
// are those bind mounts. The temp file has to be created on the CephFS mount
// itself, under that mount's .tiering directory, using a path on that mount.
package volume

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Entry is one line of mountinfo. Dev is the Linux device number, Root is
// the directory within the filesystem, and Point is where it is mounted.
type Entry struct {
	Dev   uint64
	Root  string
	Point string
}

// Containing reports the configured mount that is the longest prefix of path.
func Containing(mounts []string, path string) (string, bool) {
	path = filepath.Clean(path)
	best := ""
	for _, m := range mounts {
		m = filepath.Clean(m)
		if m == "" {
			continue
		}
		if path == m || strings.HasPrefix(path, m+string(filepath.Separator)) {
			if len(m) > len(best) {
				best = m
			}
		}
	}
	if best == "" {
		return "", false
	}
	return best, true
}

// Index is the position in mounts of the mount Containing path. Every
// gateway shares the config, so the index names the same CephFS on all of
// them while the device numbers can differ.
func Index(mounts []string, path string) (int, bool) {
	m, ok := Containing(mounts, path)
	if !ok {
		return 0, false
	}
	for i, cand := range mounts {
		if filepath.Clean(cand) == m {
			return i, true
		}
	}
	return 0, false
}

// Place returns path expressed on one of the configured CephFS mounts.
// A path that is already under one of them is returned unchanged. A path
// reached through a bind mount is rewritten using the mount table.
func Place(path string, mounts []string, table []Entry) (string, error) {
	path = filepath.Clean(path)
	if _, ok := Containing(mounts, path); ok {
		return path, nil
	}
	if len(table) == 0 {
		return "", fmt.Errorf("%s is not on a configured CephFS mount", path)
	}
	src, ok := longestPoint(table, path)
	if !ok {
		return "", fmt.Errorf("%s is not on a mounted filesystem", path)
	}
	rel := strings.TrimPrefix(path, src.Point)
	fsPath := joinRoot(src.Root, rel)
	bestLen := -1
	var dst Entry
	for _, e := range table {
		if e.Dev != src.Dev {
			continue
		}
		point := filepath.Clean(e.Point)
		match := false
		for _, m := range mounts {
			if filepath.Clean(m) == point {
				match = true
				break
			}
		}
		if !match || !rootCovers(e.Root, fsPath) {
			continue
		}
		if len(e.Root) > bestLen {
			dst = e
			dst.Point = point
			bestLen = len(e.Root)
		}
	}
	if bestLen < 0 {
		return "", fmt.Errorf("%s is not on a configured CephFS mount", path)
	}
	rest := fsPath
	if filepath.Clean(dst.Root) != "/" {
		rest = strings.TrimPrefix(fsPath, filepath.Clean(dst.Root))
	}
	if rest == "" {
		rest = "/"
	}
	return filepath.Clean(dst.Point + rest), nil
}

// Load reads this process's mount table.
func Load() ([]Entry, error) {
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	return Parse(string(b)), nil
}

// Parse reads mountinfo text. The device number uses the Linux encoding,
// which is what stat returns on the gateway.
func Parse(text string) []Entry {
	var out []Entry
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		head, _, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		fields := strings.Fields(head)
		if len(fields) < 5 {
			continue
		}
		var major, minor uint32
		if _, err := fmt.Sscanf(fields[2], "%d:%d", &major, &minor); err != nil {
			continue
		}
		out = append(out, Entry{
			Dev:   linuxDev(major, minor),
			Root:  filepath.Clean(unescape(fields[3])),
			Point: filepath.Clean(unescape(fields[4])),
		})
	}
	return out
}

func longestPoint(table []Entry, path string) (Entry, bool) {
	var best Entry
	ok := false
	for _, e := range table {
		point := filepath.Clean(e.Point)
		if path == point || strings.HasPrefix(path, point+string(filepath.Separator)) {
			if !ok || len(point) > len(best.Point) {
				e.Point = point
				best = e
				ok = true
			}
		}
	}
	return best, ok
}

func rootCovers(root, fsPath string) bool {
	root = filepath.Clean(root)
	fsPath = filepath.Clean(fsPath)
	return root == "/" || root == fsPath || strings.HasPrefix(fsPath, root+"/")
}

func joinRoot(root, rel string) string {
	root = filepath.Clean(root)
	if rel == "" || rel == "/" {
		return root
	}
	if !strings.HasPrefix(rel, "/") {
		rel = "/" + rel
	}
	if root == "/" {
		return filepath.Clean(rel)
	}
	return filepath.Clean(root + rel)
}

func unescape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			var n int
			if _, err := fmt.Sscanf(s[i+1:i+4], "%o", &n); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// linuxDev is glibc's makedev, which matches stat on Linux.
func linuxDev(major, minor uint32) uint64 {
	dev := (uint64(major) & 0x00000fff) << 8
	dev |= (uint64(major) & 0xfffff000) << 32
	dev |= (uint64(minor) & 0x000000ff) << 0
	dev |= (uint64(minor) & 0xffffff00) << 12
	return dev
}
