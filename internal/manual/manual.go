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
	// ErrTarget is returned when the destination is not hot or cold.
	ErrTarget = errors.New("target must be hot or cold")
	// ErrInProgress is returned when a gateway already holds the file.
	ErrInProgress = errors.New("migration in progress")
)

// Queue writes a forced migration record for path.
// to is "cold" (demote) or "hot" (promote). seen should already be old
// enough that min_idle does not hold the file.
func Queue(ctx context.Context, st store.Store, path string, info fsys.Info, to string, seen time.Time) (string, error) {
	if to != record.TargetHot && to != record.TargetCold {
		return "", ErrTarget
	}
	if !info.Mode.IsRegular() {
		return "", fmt.Errorf("not a regular file")
	}
	key := record.FileKey(info.Dev, info.Inode)
	rec := record.File{
		Path: path, Dev: info.Dev, Inode: info.Inode, Size: info.Size,
		MTime: info.ModTime.UnixNano(), Target: to, Force: true,
		Seen: seen.UnixNano(),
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
	cur.Dev = rec.Dev
	cur.Inode = rec.Inode
	cur.Size = rec.Size
	cur.MTime = rec.MTime
	cur.Target = to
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
	if rec.Target == record.TargetHot {
		rec.State = record.StatePromote
		rec.Tier = "cold"
		return
	}
	rec.Target = record.TargetCold
	rec.State = record.StateHot
	rec.Tier = "hot"
}
