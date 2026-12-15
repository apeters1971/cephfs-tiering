// Package record is the JSON document stored for each file in the KV bucket.
package record

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
)

type State string

const (
	StateHot       State = "hot"
	StateClaimed   State = "claimed"
	StateMigrating State = "migrating"
	StateCold      State = "cold"
	StatePromote   State = "promote"
	StatePromoted  State = "promoted"
	StateArchive   State = "archive"
	StateArchived  State = "archived"
	StateRecall    State = "recall"
	StateSkipped   State = "skipped"
	StateError     State = "error"
)

const (
	// TargetCold moves the file onto the capacity pool. An empty target means the same.
	TargetCold = "cold"
	// TargetHot moves the file onto the performance pool.
	TargetHot = "hot"
	// TargetArchive copies the file to the tape endpoint and seals the inode.
	TargetArchive = "archive"
	// TargetRecall pulls an archived file back onto a disk pool.
	TargetRecall = "recall"
)

// File is the tiering state of one inode.
//
// Inode is the inode observed when the file was queued. After a successful
// swap it is updated to the cold file's inode. Fence names the temp and hold
// files for the in-flight attempt and is kept on the cold record until the
// hold link has been removed.
type File struct {
	Path string `json:"path"`
	// Vol is the index of the CephFS mount in the config's mount list.
	// Dev is that filesystem's device number on the gateway that wrote the
	// record. Another gateway can see a different number for it.
	Vol    int    `json:"vol"`
	Dev    uint64 `json:"dev"`
	Inode  uint64 `json:"inode"`
	Size   int64  `json:"size"`
	MTime  int64  `json:"mtime"`
	State  State  `json:"state"`
	Tier   string `json:"tier,omitempty"`
	Target string `json:"target,omitempty"`
	// RecallTo is "performance" or "capacity" while Target is recall.
	RecallTo string `json:"recall_to,omitempty"`
	// Recalled stays set after a tape recall completes, so the dashboard
	// can count that file apart from a pool migration.
	Recalled bool `json:"recalled,omitempty"`
	Force    bool `json:"force,omitempty"`
	// Manual is set by migrate, enqueue, and a user archive xattr.
	// A cluster pause still claims these records. The close path, the
	// offline policy, and policy.archive leave it unset.
	Manual      bool   `json:"manual,omitempty"`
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

// FileKey names a file by volume index and inode. The device number is not
// part of the key because it is not the same on every gateway.
func FileKey(vol int, ino uint64) string {
	return fmt.Sprintf("file.%d.%d", vol, ino)
}

// ValidFence reports whether fence is a single hex path segment. A record
// from the shared store is joined onto the scratch directory, so a value
// with a slash or ".." would leave that directory.
func ValidFence(fence string) bool {
	if fence == "" || len(fence) > 64 {
		return false
	}
	for _, c := range fence {
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f':
		default:
			return false
		}
	}
	return true
}

func GatewayKey(id string) string {
	return "gw." + id
}

// Promote reports a request to move the file onto the performance pool.
func (f File) Promote() bool { return f.Target == TargetHot }

// ToArchive reports a request to copy the file to tape.
func (f File) ToArchive() bool { return f.Target == TargetArchive }

// ToRecall reports a request to pull an archived file back to disk.
func (f File) ToRecall() bool { return f.Target == TargetRecall }

// OnTape reports a pool or tape move that uses the archive worker.
func (f File) OnTape() bool { return f.ToArchive() || f.ToRecall() }

// QueueState is the state that waits to be claimed for this record's target.
func (f File) QueueState() State {
	switch {
	case f.ToArchive():
		return StateArchive
	case f.ToRecall():
		return StateRecall
	case f.Promote():
		return StatePromote
	default:
		return StateHot
	}
}

// DoneState is the state stored after the swap succeeds.
func (f File) DoneState() State {
	switch {
	case f.ToArchive():
		return StateArchived
	case f.Promote():
		return StatePromoted
	default:
		return StateCold
	}
}

// Resolve maps a tier name to the stored target.
// performance and hot are the fast pool. capacity and warm are the disk pool.
// archive and cold are tape. recallTo is set for a disk tier so a file that
// is already on tape can be pulled back there.
func Resolve(to string) (target, recallTo string, err error) {
	switch strings.ToLower(strings.TrimSpace(to)) {
	case "hot", "performance":
		return TargetHot, "performance", nil
	case "warm", "capacity":
		return TargetCold, "capacity", nil
	case "cold", "archive":
		return TargetArchive, "", nil
	default:
		return "", "", fmt.Errorf("target must be performance, capacity, or archive")
	}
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
