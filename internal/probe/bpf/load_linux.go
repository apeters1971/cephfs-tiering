//go:build linux

package bpf

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/cilium/ebpf/ringbuf"
	"golang.org/x/sys/unix"

	"cephfs-tiering/internal/probe"
)

// Probe is the fentry open/close program.
type Probe struct {
	onlyNew bool
	coll    *ebpf.Collection
	links   []link.Link
	rd      *ringbuf.Reader
	drops   *ebpf.Map
	states  *ebpf.Map
	seen    atomic.Uint64
	until   atomic.Int64
	once    sync.Once
}

func New(objectPath string, mounts []string, onlyNew bool) (*Probe, error) {
	if objectPath == "" {
		return nil, fmt.Errorf("ebpf object path is empty; build it with 'make bpf' on the gateway")
	}
	spec, err := ebpf.LoadCollectionSpec(objectPath)
	if err != nil {
		return nil, fmt.Errorf("load %s: %w", objectPath, err)
	}
	coll, err := ebpf.NewCollection(spec)
	if err != nil {
		return nil, fmt.Errorf("load ebpf: %w", err)
	}
	ok := false
	defer func() {
		if !ok {
			coll.Close()
		}
	}()
	tgid := uint32(os.Getpid())
	one := uint8(1)
	if err := coll.Maps["ignore_tgid"].Update(&tgid, &one, ebpf.UpdateAny); err != nil {
		return nil, fmt.Errorf("ignore tgid: %w", err)
	}
	if err := watchDevs(coll, mounts); err != nil {
		return nil, err
	}
	var links []link.Link
	for _, name := range []string{"on_open", "on_close"} {
		prog := coll.Programs[name]
		if prog == nil {
			return nil, fmt.Errorf("program %s missing from %s", name, objectPath)
		}
		l, err := link.AttachTracing(link.TracingOptions{Program: prog})
		if err != nil {
			for _, prev := range links {
				prev.Close()
			}
			return nil, fmt.Errorf("attach %s: %w", name, err)
		}
		links = append(links, l)
	}
	rd, err := ringbuf.NewReader(coll.Maps["events"])
	if err != nil {
		for _, l := range links {
			l.Close()
		}
		return nil, err
	}
	ok = true
	return &Probe{
		onlyNew: onlyNew,
		coll:    coll,
		links:   links,
		rd:      rd,
		drops:   coll.Maps["drops"],
		states:  coll.Maps["states"],
	}, nil
}

func watchDevs(coll *ebpf.Collection, mounts []string) error {
	if len(mounts) == 0 {
		return fmt.Errorf("no CephFS mount to probe")
	}
	var devs []uint64
	for _, m := range mounts {
		var st unix.Stat_t
		if err := unix.Stat(m, &st); err != nil {
			return fmt.Errorf("stat %s: %w", m, err)
		}
		devs = append(devs, kernelDev(uint64(st.Dev)))
	}
	if m := coll.Maps["vol_devs"]; m != nil {
		one := uint8(1)
		for _, dev := range devs {
			d := uint32(dev)
			if err := m.Update(&d, &one, ebpf.UpdateAny); err != nil {
				return fmt.Errorf("vol dev: %w", err)
			}
		}
		return nil
	}
	if len(devs) == 1 {
		var zero uint32
		if err := coll.Maps["target_dev"].Update(&zero, &devs[0], ebpf.UpdateAny); err != nil {
			return fmt.Errorf("target dev: %w", err)
		}
		return nil
	}
	return fmt.Errorf("probe object watches one filesystem; rebuild it with make bpf")
}

func (p *Probe) Close() error {
	var err error
	p.once.Do(func() {
		if p.rd != nil {
			err = p.rd.Close()
		}
		for _, l := range p.links {
			l.Close()
		}
		if p.coll != nil {
			p.coll.Close()
		}
	})
	return err
}

func (p *Probe) IsOpen(dev, ino uint64) bool {
	if p.states == nil {
		return false
	}
	key := inodeKey{Dev: kernelDev(dev), Ino: ino}
	var val stateVal
	if err := p.states.Lookup(&key, &val); err != nil {
		return false
	}
	return val.Opens > 0
}

func (p *Probe) Degraded() bool {
	p.noteDrops()
	return time.Now().UnixNano() < p.until.Load()
}

func (p *Probe) noteDrops() {
	if p.drops == nil {
		return
	}
	var k uint32
	var v uint64
	if err := p.drops.Lookup(&k, &v); err != nil {
		return
	}
	prev := p.seen.Swap(v)
	if prev != 0 && v > prev {
		p.until.Store(time.Now().Add(30 * time.Second).UnixNano())
	}
}

func (p *Probe) Run(ctx context.Context, out chan<- probe.Candidate) error {
	defer p.Close()
	go func() {
		<-ctx.Done()
		p.rd.Close()
	}()
	for {
		rec, err := p.rd.Read()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		p.noteDrops()
		ev, err := ParseEvent(rec.RawSample)
		if err != nil || !isCandidate(ev, p.onlyNew) {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case out <- probe.Candidate{Path: ev.Path, Dev: ev.Dev, Inode: ev.Inode, Size: ev.Size}:
		}
	}
}

type inodeKey struct {
	Dev uint64
	Ino uint64
}

type stateVal struct {
	Opens   int32
	Created uint8
	Written uint8
	Pad     [2]uint8
}
