// Package record is the JSON document stored for each file in the KV bucket.
package record

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
)

type State string

const (
	StateHot       State = "hot"
	StateClaimed   State = "claimed"
	StateMigrating State = "migrating"
	StateCold      State = "cold"
	StatePromote   State = "promote"
	StatePromoted  State = "promoted"
	StateSkipped   State = "skipped"
	StateError     State = "error"
)

const (
	// TargetCold moves the file onto the cold pool. An empty target means the same.
	TargetCold = "cold"
	// TargetHot moves the file onto the hot pool.
	TargetHot = "hot"
)

// File is the tiering state of one inode.
//
// Inode is the inode observed when the file was queued. After a successful
// swap it is updated to the cold file's inode. Fence names the temp and hold
// files for the in-flight attempt and is kept on the cold record until the
// hold link has been removed.
type File struct {
	Path        string `json:"path"`
	Dev         uint64 `json:"dev"`
	Inode       uint64 `json:"inode"`
	Size        int64  `json:"size"`
	MTime       int64  `json:"mtime"`
	State       State  `json:"state"`
	Tier        string `json:"tier,omitempty"`
	Target      string `json:"target,omitempty"`
	Force       bool   `json:"force,omitempty"`
	Owner       string `json:"owner,omitempty"`
	Fence       string `json:"fence,omitempty"`
	LeaseUntil  int64  `json:"lease_until,omitempty"`
	Attempts    int    `json:"attempts,omitempty"`
	NotBefore   int64  `json:"not_before,omitempty"`
	LastError   string `json:"last_error,omitempty"`
	FrozenSize  int64  `json:"frozen_size,omitempty"`
	FrozenMTime int64  `json:"frozen_mtime,omitempty"`
	Seen        int64  `json:"seen,omitempty"`
}

func FileKey(dev, ino uint64) string {
	return fmt.Sprintf("file.%d.%d", dev, ino)
}

func GatewayKey(id string) string {
	return "gw." + id
}

// Promote reports a request to move the file onto the hot pool.
func (f File) Promote() bool { return f.Target == TargetHot }

// QueueState is the state that waits to be claimed for this record's target.
func (f File) QueueState() State {
	if f.Promote() {
		return StatePromote
	}
	return StateHot
}

// DoneState is the state stored after the swap succeeds.
func (f File) DoneState() State {
	if f.Promote() {
		return StatePromoted
	}
	return StateCold
}

// ScanKey is the cursor for one directory's CephFS rctime.
// The path itself is not a legal KV key, so the name is a hash of the
// cleaned path and the path is stored in the value.
func ScanKey(path string) string {
	sum := sha256.Sum256([]byte(filepath.Clean(path)))
	return "scan." + hex.EncodeToString(sum[:])
}

func (f File) Marshal() ([]byte, error) {
	return json.Marshal(f)
}

func Unmarshal(b []byte) (File, error) {
	var f File
	err := json.Unmarshal(b, &f)
	return f, err
}
