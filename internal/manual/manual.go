// Package manual queues one file for migration, bypassing the online and
// offline policies. The running agents claim the record and perform the swap.
package manual

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
)

var (
	// ErrTarget is returned when the destination is not a known tier.
	ErrTarget = errors.New("target must be performance, capacity, or archive")
	// ErrInProgress is returned when a gateway already holds the file.
	ErrInProgress = errors.New("migration in progress")
)

// Queue writes a forced migration record for path.
// to is hot, cold, archive, or recall. recallTo is performance or capacity
// when to is recall. vol is the index of the file's CephFS mount in the
// config. seen should already be old enough that min_idle does not hold the
// file.
func Queue(ctx context.Context, st store.Store, path string, vol int, info fsys.Info, to, recallTo string, seen time.Time) (string, error) {
	switch to {
	case record.TargetHot, record.TargetCold, record.TargetArchive, record.TargetRecall:
	default:
		return "", ErrTarget
	}
	if to == record.TargetRecall && recallTo != "performance" && recallTo != "capacity" {
		return "", ErrTarget
	}
	if !info.Mode.IsRegular() {
		return "", fmt.Errorf("not a regular file")
	}
	key := record.FileKey(vol, info.Inode)
	rec := record.File{
		Path: path, Vol: vol, Dev: info.Dev, Inode: info.Inode, Size: info.Size,
		MTime: info.ModTime.UnixNano(), Target: to, RecallTo: recallTo, Force: true,
		Manual: true, Seen: seen.UnixNano(),
	}
	applyDirection(&rec)
	buf, err := rec.Marshal()
	if err != nil {
		return "", err
	}
	if _, err := st.Create(ctx, key, buf); err == nil {
		return key, nil
	} else if !errors.Is(err, store.ErrConflict) {
		return "", err
	}
	raw, rev, err := st.Get(ctx, key)
	if err != nil {
		return "", err
	}
	cur, err := record.Unmarshal(raw)
	if err != nil {
		return "", err
	}
	switch cur.State {
	case record.StateClaimed, record.StateMigrating:
		return "", ErrInProgress
	}
	cur.Path = rec.Path
	cur.Vol = rec.Vol
	cur.Dev = rec.Dev
	cur.Inode = rec.Inode
	cur.Size = rec.Size
	cur.MTime = rec.MTime
	cur.Target = to
	cur.RecallTo = recallTo
	cur.Recalled = false
	cur.Force = true
	cur.Seen = rec.Seen
	cur.Owner = ""
	cur.Fence = ""
	cur.LeaseUntil = 0
	cur.Attempts = 0
	cur.NotBefore = 0
	cur.LastError = ""
	applyDirection(&cur)
	buf, err = cur.Marshal()
	if err != nil {
		return "", err
	}
	if _, err := st.CAS(ctx, key, buf, rev); err != nil {
		return "", err
	}
	return key, nil
}

func applyDirection(rec *record.File) {
	switch rec.Target {
	case record.TargetHot:
		rec.State = record.StatePromote
		rec.Tier = "cold"
	case record.TargetArchive:
		rec.State = record.StateArchive
		rec.Tier = "disk"
	case record.TargetRecall:
		rec.State = record.StateRecall
		rec.Tier = "archive"
	default:
		rec.Target = record.TargetCold
		rec.State = record.StateHot
		rec.Tier = "hot"
	}
}
