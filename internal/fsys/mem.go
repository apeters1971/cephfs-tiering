package fsys

import (
	"bytes"
	"io"
	"os"
	"sort"
	"sync"
	"time"
)

type inode struct {
	id        uint64
	dev       uint64
	data      []byte
	mtime     time.Time
	immutable bool
	layoutSet bool
	pool      string
	nlink     int
	mode      os.FileMode
	locked    bool
	dir       bool
	atime     time.Time
	xattr     map[string]string
	uid       int
	gid       int
}

// Mem is an in-memory filesystem with rename, hardlink, and immutable.
type Mem struct {
	// NoImmutable makes SetImmutable return ErrUnsupported, as on CephFS.
	NoImmutable bool

	mu       sync.Mutex
	nodes    map[string]*inode
	next     uint64
	Renames  int
	trigger  int
	onStat   func(path string)
	statNest int
	total    uint64
	avail    uint64
}

func NewMem() *Mem {
	return &Mem{nodes: make(map[string]*inode), next: 1}
}

// Seed creates a regular file with a fixed inode.
func (m *Mem) Seed(path string, dev, ino uint64, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes[path] = &inode{
		id:    ino,
		dev:   dev,
		data:  append([]byte(nil), data...),
		mtime: time.Unix(1_000, 0),
		atime: time.Unix(1_000, 0),
		nlink: 1,
		mode:  0o644,
	}
	if ino >= m.next {
		m.next = ino + 1
	}
}

// Bump changes size and mtime even if the file is immutable.
// Tests use it to simulate a write that landed despite the freeze.
func (m *Mem) Bump(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil || ino.dir {
		return
	}
	ino.data = append(ino.data, '!')
	ino.mtime = ino.mtime.Add(time.Nanosecond)
}

// OnStat runs after every stat of a file. It must not call Stat.
func (m *Mem) OnStat(fn func(path string)) {
	m.mu.Lock()
	m.onStat = fn
	m.mu.Unlock()
}

// ArmRenameWrite makes the next Rename append a byte to the destination
// inode before the directory entry changes. That is the race the hold link
// is there to catch.
func (m *Mem) ArmRenameWrite() {
	m.mu.Lock()
	m.trigger = 1
	m.mu.Unlock()
}

func (m *Mem) LayoutPool(path string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ino := m.nodes[path]; ino != nil {
		return ino.pool
	}
	return ""
}

func (m *Mem) EnsureCold(tempDir, holdDir, pool string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes[tempDir] = m.dir(pool)
	m.nodes[holdDir] = m.dir("")
	return nil
}

func (m *Mem) EnsureNoBackup(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.nodes[dir]; !ok {
		m.nodes[dir] = m.dir("")
	}
	marker := dir + "/.nobackup"
	if _, ok := m.nodes[marker]; ok {
		return nil
	}
	ino := &inode{id: m.next, dev: 1, nlink: 1, mode: 0o600}
	m.next++
	m.nodes[marker] = ino
	return nil
}

func (m *Mem) dir(pool string) *inode {
	id := m.next
	m.next++
	return &inode{id: id, dev: 1, nlink: 1, mode: os.ModeDir | 0o700, dir: true, pool: pool, layoutSet: pool != ""}
}

func (m *Mem) Stat(path string) (Info, error) {
	m.mu.Lock()
	ino := m.nodes[path]
	fn := m.onStat
	if ino == nil {
		m.mu.Unlock()
		return Info{}, os.ErrNotExist
	}
	info := Info{
		Size: int64(len(ino.data)), ModTime: ino.mtime, AccessTime: ino.atime,
		Inode: ino.id, Dev: ino.dev, Mode: ino.mode, Uid: ino.uid, Gid: ino.gid,
	}
	if ino.dir {
		info.Mode |= os.ModeDir
	}
	if info.Dev == 0 {
		info.Dev = 1
	}
	m.mu.Unlock()
	if fn != nil && m.statNest == 0 {
		m.statNest++
		fn(path)
		m.statNest--
	}
	return info, nil
}

func (m *Mem) Open(path string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil || ino.dir {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), ino.data...))), nil
}

func (m *Mem) Create(path string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.nodes[path]; ok {
		return nil, os.ErrExist
	}
	ino := &inode{id: m.next, dev: 1, mtime: time.Unix(2_000, 0), nlink: 1, mode: 0o644}
	m.next++
	m.nodes[path] = ino
	return &memFile{m: m, path: path, ino: ino}, nil
}

func (m *Mem) OpenWrite(path string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil || ino.dir {
		return nil, os.ErrNotExist
	}
	if ino.immutable {
		return nil, ErrImmutable
	}
	ino.data = nil
	ino.mtime = ino.mtime.Add(time.Nanosecond)
	return &memFile{m: m, path: path, ino: ino}, nil
}

func (m *Mem) SetLayoutPool(path, pool string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	if len(ino.data) != 0 {
		return ErrLayout
	}
	ino.pool = pool
	ino.layoutSet = true
	return nil
}

func (m *Mem) Link(oldpath, newpath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[oldpath]
	if ino == nil || ino.dir {
		return os.ErrNotExist
	}
	if _, ok := m.nodes[newpath]; ok {
		return os.ErrExist
	}
	if ino.immutable {
		return ErrImmutable
	}
	ino.nlink++
	m.nodes[newpath] = ino
	return nil
}

func (m *Mem) Rename(oldpath, newpath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	src := m.nodes[oldpath]
	if src == nil {
		return os.ErrNotExist
	}
	m.Renames++
	if m.trigger > 0 {
		if dst := m.nodes[newpath]; dst != nil && !dst.dir && !dst.immutable {
			dst.data = append(dst.data, 'X')
			dst.mtime = dst.mtime.Add(time.Nanosecond)
			m.trigger--
		}
	}
	if dst := m.nodes[newpath]; dst != nil && dst != src {
		dst.nlink--
	}
	delete(m.nodes, newpath)
	m.nodes[newpath] = src
	delete(m.nodes, oldpath)
	return nil
}

func (m *Mem) Remove(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	if ino.immutable && !ino.dir {
		return ErrImmutable
	}
	delete(m.nodes, path)
	ino.nlink--
	return nil
}

func (m *Mem) SetImmutable(path string, on bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	if m.NoImmutable {
		return ErrUnsupported
	}
	ino.immutable = on
	return nil
}

func (m *Mem) Lock(path string) (func() error, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return nil, os.ErrNotExist
	}
	if ino.locked {
		return nil, ErrBusy
	}
	ino.locked = true
	return func() error {
		m.mu.Lock()
		ino.locked = false
		m.mu.Unlock()
		return nil
	}, nil
}

func (m *Mem) SyncDir(string) error { return nil }

func (m *Mem) SameVolume(path, dir string) (bool, error) {
	a, err := m.Stat(path)
	if err != nil {
		return false, err
	}
	b, err := m.Stat(dir)
	if err != nil {
		return false, err
	}
	return a.Dev == b.Dev, nil
}

// Mkdir creates a directory node so a scan can walk parent paths.
func (m *Mem) Mkdir(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.nodes[path]; ok {
		return
	}
	m.nodes[path] = m.dir("")
}

// SetTimes overrides atime and mtime for policy tests.
func (m *Mem) SetTimes(path string, atime, mtime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return
	}
	ino.atime = atime
	ino.mtime = mtime
}

// SetUsage fixes the numbers returned by Usage.
func (m *Mem) SetUsage(total, avail uint64) {
	m.mu.Lock()
	m.total, m.avail = total, avail
	m.mu.Unlock()
}

func (m *Mem) SetXattr(path, name, val string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	if ino.xattr == nil {
		ino.xattr = make(map[string]string)
	}
	ino.xattr[name] = val
	return nil
}

func (m *Mem) RemoveXattr(path, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	delete(ino.xattr, name)
	return nil
}

func (m *Mem) XattrBytes(path, name string) ([]byte, error) {
	s, err := m.Xattr(path, name)
	if err != nil {
		return nil, err
	}
	return []byte(s), nil
}

func (m *Mem) SetXattrBytes(path, name string, val []byte) error {
	return m.SetXattr(path, name, string(val))
}

func (m *Mem) Chown(path string, uid, gid int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	ino.uid = uid
	ino.gid = gid
	return nil
}

func (m *Mem) Chmod(path string, mode os.FileMode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	ino.mode = (ino.mode & os.ModeType) | (mode & modeBits)
	return nil
}

func (m *Mem) Chtimes(path string, atime, mtime time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return os.ErrNotExist
	}
	ino.atime = atime
	ino.mtime = mtime
	return nil
}

func (m *Mem) ListXattr(path string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return nil, os.ErrNotExist
	}
	names := make([]string, 0, len(ino.xattr))
	for name := range ino.xattr {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (m *Mem) Xattr(path, name string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil {
		return "", os.ErrNotExist
	}
	val, ok := ino.xattr[name]
	if !ok {
		return "", os.ErrNotExist
	}
	return val, nil
}

func (m *Mem) Usage(string) (Usage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Usage{Total: m.total, Avail: m.avail}, nil
}

func (m *Mem) ListDir(path string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.nodes[path]
	if ino == nil || !ino.dir {
		return nil, os.ErrNotExist
	}
	prefix := path + "/"
	var names []string
	for p := range m.nodes {
		if len(p) > len(prefix) && p[:len(prefix)] == prefix && !bytes.Contains([]byte(p[len(prefix):]), []byte("/")) {
			names = append(names, p[len(prefix):])
		}
	}
	return names, nil
}

type memFile struct {
	m    *Mem
	path string
	ino  *inode
}

func (f *memFile) Write(p []byte) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if f.ino.immutable {
		return 0, ErrImmutable
	}
	if !f.ino.layoutSet {
		return 0, ErrLayout
	}
	f.ino.data = append(f.ino.data, p...)
	f.ino.mtime = f.ino.mtime.Add(time.Nanosecond)
	return len(p), nil
}

func (f *memFile) Close() error { return nil }
func (f *memFile) Sync() error  { return nil }
func (f *memFile) Name() string { return f.path }
