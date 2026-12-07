//go:build linux

// Package fan watches the CephFS mount with fanotify.
// knfsd opens and closes go through the VFS, so they show up here.
package fan

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"cephfs-tiering/internal/probe"
)

// Probe is a fanotify open/close watcher.
type Probe struct {
	mount string
	fd    int
	tr    *probe.Tracker
	self  int
	mu    sync.Mutex
	pids  map[int]bool
	once  sync.Once
}

func New(mounts []string, onlyNew bool) (probe.Probe, error) {
	if len(mounts) == 0 {
		return nil, fmt.Errorf("no CephFS mount to probe")
	}
	fd, err := unix.FanotifyInit(unix.FAN_CLOEXEC|unix.FAN_NONBLOCK, uint(unix.O_RDONLY))
	if err != nil {
		return nil, fmt.Errorf("fanotify_init: %w", err)
	}
	mask := uint64(unix.FAN_OPEN | unix.FAN_CLOSE)
	if err := markMounts(fd, mounts, mask); err != nil {
		unix.Close(fd)
		return nil, err
	}
	return &Probe{
		mount: mounts[0],
		fd:    fd,
		tr:    probe.NewTracker(onlyNew),
		self:  os.Getpid(),
		pids:  map[int]bool{os.Getpid(): true},
	}, nil
}

// markMounts watches each CephFS, including letter bind mounts of the same
// filesystem. A mount mark does not see those binds, so a gateway with more
// than one CephFS requires the filesystem mark.
func markMounts(fd int, mounts []string, mask uint64) error {
	marked := true
	for _, m := range mounts {
		err := unix.FanotifyMark(fd, unix.FAN_MARK_ADD|unix.FAN_MARK_FILESYSTEM, mask, unix.AT_FDCWD, m)
		if err != nil {
			marked = false
			break
		}
	}
	if marked {
		return nil
	}
	for _, m := range mounts {
		_ = unix.FanotifyMark(fd, unix.FAN_MARK_REMOVE|unix.FAN_MARK_FILESYSTEM, mask, unix.AT_FDCWD, m)
		if err := unix.FanotifyMark(fd, unix.FAN_MARK_ADD|unix.FAN_MARK_MOUNT, mask, unix.AT_FDCWD, m); err != nil {
			return fmt.Errorf("fanotify_mark %s: %w", m, err)
		}
	}
	if len(mounts) > 1 {
		return fmt.Errorf("fanotify filesystem mark is required to see letter bind mounts")
	}
	return nil
}

func (p *Probe) IsOpen(dev, ino uint64) bool { return p.tr.IsOpen(dev, ino) }
func (p *Probe) Degraded() bool              { return p.tr.Degraded() }

func (p *Probe) Close() error {
	var err error
	p.once.Do(func() {
		if p.fd >= 0 {
			err = unix.Close(p.fd)
			p.fd = -1
		}
	})
	return err
}

func (p *Probe) Run(ctx context.Context, out chan<- probe.Candidate) error {
	defer p.Close()
	buf := make([]byte, 64*1024)
	metaSize := int(unsafe.Sizeof(unix.FanotifyEventMetadata{}))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		pollfd := []unix.PollFd{{Fd: int32(p.fd), Events: unix.POLLIN}}
		_, err := unix.Poll(pollfd, 200)
		if err != nil && err != syscall.EINTR {
			return err
		}
		for {
			n, err := unix.Read(p.fd, buf)
			if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
				break
			}
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return err
			}
			off := 0
			for off+metaSize <= n {
				meta := *(*unix.FanotifyEventMetadata)(unsafe.Pointer(&buf[off]))
				if meta.Event_len == 0 || int(meta.Event_len) < metaSize {
					return fmt.Errorf("fanotify event length %d", meta.Event_len)
				}
				if meta.Vers != unix.FANOTIFY_METADATA_VERSION {
					return fmt.Errorf("fanotify metadata version %d", meta.Vers)
				}
				p.handle(ctx, meta, out)
				off += int(meta.Event_len)
				if off > n {
					break
				}
			}
		}
	}
}

func (p *Probe) handle(ctx context.Context, meta unix.FanotifyEventMetadata, out chan<- probe.Candidate) {
	if meta.Mask&unix.FAN_Q_OVERFLOW != 0 {
		p.tr.NoteDrop()
	}
	if meta.Fd < 0 {
		return
	}
	fd := int(meta.Fd)
	defer unix.Close(fd)
	if p.isSelf(int(meta.Pid)) {
		return
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return
	}
	path, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
	if err != nil || strings.HasSuffix(path, " (deleted)") {
		return
	}
	ev := probe.Event{
		Path:  path,
		Dev:   uint64(st.Dev),
		Inode: uint64(st.Ino),
		Size:  int64(st.Size),
		PID:   uint32(meta.Pid),
	}
	if meta.Mask&unix.FAN_OPEN != 0 {
		ev.Op = probe.OpOpen
		ev.Created = st.Size == 0
		if c, ok := p.tr.Observe(ev); ok {
			p.send(ctx, out, c)
		}
	}
	if meta.Mask&unix.FAN_CLOSE != 0 {
		ev.Op = probe.OpClose
		ev.Written = meta.Mask&unix.FAN_CLOSE_WRITE != 0
		ev.Created = false
		if c, ok := p.tr.Observe(ev); ok {
			p.send(ctx, out, c)
		}
	}
}

func (p *Probe) send(ctx context.Context, out chan<- probe.Candidate, c probe.Candidate) {
	select {
	case <-ctx.Done():
	case out <- c:
	}
}

func (p *Probe) isSelf(pid int) bool {
	if pid <= 0 {
		return false
	}
	p.mu.Lock()
	self, ok := p.pids[pid]
	p.mu.Unlock()
	if ok {
		return self
	}
	self = tgid(pid) == p.self
	p.mu.Lock()
	p.pids[pid] = self
	p.mu.Unlock()
	return self
}

func tgid(pid int) int {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "Tgid:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return -1
		}
		n, err := strconv.Atoi(fields[1])
		if err != nil {
			return -1
		}
		return n
	}
	return -1
}
