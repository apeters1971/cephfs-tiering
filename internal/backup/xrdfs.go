package backup

import (
	"context"
	"fmt"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"time"
)

// Xrdfs lists, stats, and removes root:// paths. Bin defaults to xrdfs.
type Xrdfs struct {
	Bin string
}

// Stat is the size and kind xrdfs stat reports.
type Stat struct {
	Size  int64
	IsDir bool
}

func (x Xrdfs) bin() string {
	if x.Bin != "" {
		return x.Bin
	}
	return "xrdfs"
}

// List returns the base names in a root:// directory. A missing directory
// is an empty list.
func (x Xrdfs) List(ctx context.Context, rootURL string) ([]string, error) {
	host, p, err := splitRoot(rootURL)
	if err != nil {
		return nil, err
	}
	out, err := x.run(ctx, host, "ls", p)
	if err != nil {
		if missingXrd(out, err) {
			return nil, nil
		}
		return nil, err
	}
	return parseList(string(out)), nil
}

// Cat reads one root:// file. Stderr is kept out of the bytes so a JSON
// document stays parseable.
func (x Xrdfs) Cat(ctx context.Context, rootURL string) ([]byte, error) {
	host, p, err := splitRoot(rootURL)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, x.bin(), host, "cat", p)
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("xrdfs cat %s: %w", p, err)
	}
	return out, nil
}

// Stat reads the size and directory flag of one root:// path.
func (x Xrdfs) Stat(ctx context.Context, rootURL string) (Stat, error) {
	host, p, err := splitRoot(rootURL)
	if err != nil {
		return Stat{}, err
	}
	out, err := x.run(ctx, host, "stat", p)
	if err != nil {
		return Stat{}, err
	}
	st, ok := parseStat(string(out))
	if !ok {
		return Stat{}, fmt.Errorf("xrdfs stat %s: no size", rootURL)
	}
	return st, nil
}

// RemoveTree deletes a root:// file, or a directory and the entries inside it.
// A missing path is not removed. Depth is capped so a listing mistake cannot
// walk out of an archive directory.
func (x Xrdfs) RemoveTree(ctx context.Context, rootURL string) (bool, error) {
	return x.removeTree(ctx, rootURL, 0)
}

func (x Xrdfs) removeTree(ctx context.Context, rootURL string, depth int) (bool, error) {
	if depth > 6 {
		return false, fmt.Errorf("xrdfs rm %s: directory is too deep", rootURL)
	}
	st, err := x.Stat(ctx, rootURL)
	if err != nil {
		if missingXrd(nil, err) {
			return false, nil
		}
		return false, err
	}
	host, p, err := splitRoot(rootURL)
	if err != nil {
		return false, err
	}
	if !st.IsDir {
		_, err = x.run(ctx, host, "rm", p)
		if err != nil && !missingXrd(nil, err) {
			return false, err
		}
		return true, nil
	}
	names, err := x.List(ctx, rootURL)
	if err != nil {
		return false, err
	}
	for _, name := range names {
		if name == "" || name == "." || name == ".." {
			continue
		}
		if _, err := x.removeTree(ctx, JoinRoot(rootURL, name), depth+1); err != nil {
			return false, err
		}
	}
	_, err = x.run(ctx, host, "rmdir", p)
	if err != nil && !missingXrd(nil, err) {
		return false, err
	}
	return true, nil
}

func (x Xrdfs) run(ctx context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, x.bin(), args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			return out, fmt.Errorf("xrdfs %s: %w", strings.Join(args, " "), err)
		}
		return out, fmt.Errorf("xrdfs %s: %w: %s", strings.Join(args, " "), err, msg)
	}
	return out, nil
}

// JoinRoot appends one path element to a root:// directory.
func JoinRoot(root, name string) string {
	return strings.TrimRight(strings.TrimSpace(root), "/") + "/" + strings.Trim(name, "/")
}

// splitRoot separates root://host[:port]//eos/path into the xrdfs host
// argument and the absolute path. The double slash is the XRootD path.
func splitRoot(url string) (host, path string, err error) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(url), "root://")
	if !ok || rest == "" {
		return "", "", fmt.Errorf("%s is not a root URL", url)
	}
	if i := strings.IndexByte(rest, '?'); i >= 0 {
		rest = rest[:i]
	}
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return "", "", fmt.Errorf("%s has no path", url)
	}
	authority := rest[:slash]
	path = rest[slash:]
	for strings.HasPrefix(path, "//") {
		path = path[1:]
	}
	if path == "" || path == "/" {
		return "", "", fmt.Errorf("%s has no path", url)
	}
	return "root://" + authority, path, nil
}

func parseList(out string) []string {
	var names []string
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "xrdfs:") || strings.HasPrefix(line, "[") {
			continue
		}
		// A long listing ends with the path. A plain listing is the path.
		fields := strings.Fields(line)
		p := fields[len(fields)-1]
		name := path.Base(strings.TrimRight(p, "/"))
		if name == "" || name == "." || name == "/" || name == ".." {
			continue
		}
		names = append(names, name)
	}
	return names
}

func parseStat(out string) (Stat, bool) {
	var st Stat
	saw := false
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if v, ok := strings.CutPrefix(line, "Size:"); ok {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err == nil {
				st.Size = n
				saw = true
			}
		}
		if strings.Contains(line, "IsDir") {
			st.IsDir = true
			saw = true
		}
	}
	return st, saw
}

func missingXrd(out []byte, err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error() + " " + string(out))
	return strings.Contains(msg, "no such file") || strings.Contains(msg, "not found") || strings.Contains(msg, "does not exist")
}

// ZipProgress counts ZIP volumes in the newest archive directory under
// zipRoot that is not the recorded full or incremental. The text is empty
// when that directory has no volumes yet.
func ZipProgress(ctx context.Context, x Xrdfs, zipRoot, base, incr string) (string, error) {
	if !strings.HasPrefix(strings.TrimSpace(zipRoot), "root://") {
		return "", nil
	}
	names, err := x.List(ctx, zipRoot)
	if err != nil {
		return "", err
	}
	best, bestAt := "", time.Time{}
	for _, name := range names {
		when, ok := archiveWhen(name)
		if !ok || name == base || name == incr {
			continue
		}
		if best == "" || when.After(bestAt) {
			best, bestAt = name, when
		}
	}
	if best == "" {
		return "", nil
	}
	files, err := x.List(ctx, JoinRoot(zipRoot, best))
	if err != nil {
		return "", err
	}
	var n int
	var total int64
	for _, name := range files {
		if !zipVolume(name) {
			continue
		}
		st, err := x.Stat(ctx, JoinRoot(JoinRoot(zipRoot, best), name))
		if err != nil || st.IsDir {
			continue
		}
		n++
		total += st.Size
	}
	return formatZipProgress(n, total), nil
}

func zipVolume(name string) bool {
	if name == "archive.zip" {
		return true
	}
	mid, ok := strings.CutPrefix(name, "archive.")
	if !ok {
		return false
	}
	mid, ok = strings.CutSuffix(mid, ".zip")
	if !ok || mid == "" {
		return false
	}
	for _, c := range mid {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func formatZipProgress(files int, n int64) string {
	if files <= 0 {
		return ""
	}
	word := "ZIP files"
	if files == 1 {
		word = "ZIP file"
	}
	return fmt.Sprintf("%d %s · %s", files, word, formatSize(n))
}

func formatSize(n int64) string {
	if n < 0 {
		n = 0
	}
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div := int64(unit)
	exp := 0
	for v := n / unit; v >= unit && exp < 4; v /= unit {
		div *= unit
		exp++
	}
	val := float64(n) / float64(div)
	suffix := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}[exp]
	if val >= 10 {
		return fmt.Sprintf("%.0f %s", val, suffix)
	}
	text := fmt.Sprintf("%.1f %s", val, suffix)
	return strings.Replace(text, ".0 ", " ", 1)
}
