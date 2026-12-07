package dash

import (
	"context"
	"encoding/json"
	"time"

	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/membership"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
)

// Tiering is the current population of file records in the shared store.
type Tiering struct {
	Queued    int   `json:"queued"`
	Running   int   `json:"running"`
	Executed  int   `json:"executed"`
	Failed    int   `json:"failed"`
	Skipped   int   `json:"skipped"`
	BytesWait int64 `json:"bytes_queued"`
	BytesDone int64 `json:"bytes_executed"`
}

// RunningBackup is one tree whose lease says a backup is in progress.
type RunningBackup struct {
	Path  string `json:"path"`
	Owner string `json:"owner"`
	Kind  string `json:"kind"`
}

// Backups is the current backup records in the shared store.
type Backups struct {
	Trees     int             `json:"trees"`
	Running   int             `json:"running"`
	Full      int             `json:"full"`
	Incr      int             `json:"incremental"`
	Merging   int             `json:"merging"`
	FullBytes int64           `json:"full_bytes"`
	IncrBytes int64           `json:"incremental_bytes"`
	Active    []RunningBackup `json:"active"`
}

// View is one dashboard sample.
type View struct {
	Node           string    `json:"node"`
	Gateways       int       `json:"gateways"`
	Now            time.Time `json:"now"`
	Tiering        Tiering   `json:"tiering"`
	Timeline       []Point   `json:"timeline"`
	Backup         Backups   `json:"backup"`
	BackupTimeline []Point   `json:"backup_timeline"`
}

// Snapshot reads the shared store. Counts and both timelines include every gateway.
func Snapshot(ctx context.Context, node string, st store.Store) (View, error) {
	now := time.Now()
	tier, back, err := ClusterTimeline(ctx, st, now)
	if err != nil {
		return View{}, err
	}
	view := View{
		Node: node, Now: now,
		Timeline: tier, BackupTimeline: back,
	}
	gws, err := st.List(ctx, "gw.")
	if err != nil {
		return view, err
	}
	var beats []membership.Beat
	for _, kv := range gws {
		var beat membership.Beat
		if json.Unmarshal(kv.Value, &beat) == nil {
			beats = append(beats, beat)
		}
	}
	view.Gateways = len(membership.Live(beats, now, 6*time.Second))

	files, err := st.List(ctx, "file.")
	if err != nil {
		return view, err
	}
	for _, kv := range files {
		rec, err := record.Unmarshal(kv.Value)
		if err != nil {
			continue
		}
		switch rec.State {
		case record.StateHot, record.StatePromote, record.StateArchive, record.StateRecall:
			view.Tiering.Queued++
			view.Tiering.BytesWait += rec.Size
		case record.StateClaimed, record.StateMigrating:
			view.Tiering.Running++
			view.Tiering.BytesWait += rec.Size
		case record.StateCold, record.StatePromoted, record.StateArchived:
			view.Tiering.Executed++
			view.Tiering.BytesDone += rec.Size
		case record.StateError:
			view.Tiering.Failed++
		case record.StateSkipped:
			view.Tiering.Skipped++
		}
	}

	trees, err := st.List(ctx, "bk.")
	if err != nil {
		return view, err
	}
	for _, kv := range trees {
		var st backup.State
		if json.Unmarshal(kv.Value, &st) != nil || st.Path == "" {
			continue
		}
		view.Backup.Trees++
		if st.Base != "" {
			view.Backup.Full++
			view.Backup.FullBytes += st.BaseBytes
		}
		if st.Incr != "" {
			view.Backup.Incr++
			view.Backup.IncrBytes += st.IncrBytes
		}
		if st.PendingMerge {
			view.Backup.Merging++
		}
		if st.BusyUntil > now.UnixNano() {
			view.Backup.Running++
			if len(view.Backup.Active) < 12 {
				view.Backup.Active = append(view.Backup.Active, RunningBackup{
					Path: st.Path, Owner: st.Owner, Kind: backupKind(st),
				})
			}
		}
	}
	return view, nil
}

func backupKind(st backup.State) string {
	switch {
	case st.PendingMerge:
		return "merge"
	case st.Base == "":
		return "full"
	default:
		return "incremental"
	}
}
