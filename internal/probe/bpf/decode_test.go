package bpf

import (
	"encoding/binary"
	"testing"
)

func TestParseEvent(t *testing.T) {
	buf := make([]byte, eventSize)
	binary.LittleEndian.PutUint64(buf[0:8], 42)
	binary.LittleEndian.PutUint64(buf[8:16], 7)
	binary.LittleEndian.PutUint64(buf[16:24], 99)
	binary.LittleEndian.PutUint32(buf[24:28], 1000)
	binary.LittleEndian.PutUint32(buf[28:32], opClose)
	binary.LittleEndian.PutUint32(buf[32:36], flagCreate|flagWrite)
	path := "/mnt/cephfs/a"
	copy(buf[40:], path)
	binary.LittleEndian.PutUint32(buf[36:40], uint32(len(path)+1))
	ev, err := ParseEvent(buf)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Inode != 42 || ev.Dev != 7 || ev.Size != 99 || ev.Path != path || !ev.Created || !ev.Written {
		t.Fatalf("%+v", ev)
	}
	if !isCandidate(ev, true) {
		t.Fatal("expected candidate")
	}
}
