package bpf

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"cephfs-tiering/internal/probe"
)

const (
	eventSize  = 296
	flagCreate = 1
	flagWrite  = 2
	opClose    = 2
)

// ParseEvent decodes one ringbuf record from probe.c.
func ParseEvent(b []byte) (probe.Event, error) {
	if len(b) < eventSize {
		return probe.Event{}, fmt.Errorf("event is %d bytes, want %d", len(b), eventSize)
	}
	flags := binary.LittleEndian.Uint32(b[32:36])
	pathLen := int(binary.LittleEndian.Uint32(b[36:40]))
	raw := b[40:296]
	if pathLen > 0 && pathLen <= len(raw) {
		raw = raw[:pathLen]
	}
	path := string(bytes.TrimRight(raw, "\x00"))
	return probe.Event{
		Inode:   binary.LittleEndian.Uint64(b[0:8]),
		Dev:     userDev(binary.LittleEndian.Uint64(b[8:16])),
		Size:    int64(binary.LittleEndian.Uint64(b[16:24])),
		PID:     binary.LittleEndian.Uint32(b[24:28]),
		Op:      probe.Op(binary.LittleEndian.Uint32(b[28:32])),
		Created: flags&flagCreate != 0,
		Written: flags&flagWrite != 0,
		Path:    path,
	}, nil
}

func isCandidate(ev probe.Event, onlyNew bool) bool {
	if ev.Op != opClose || ev.Path == "" {
		return false
	}
	if onlyNew && !ev.Created {
		return false
	}
	if !ev.Created && !ev.Written {
		return false
	}
	return true
}
