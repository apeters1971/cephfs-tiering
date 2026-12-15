package dash

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"cephfs-tiering/internal/backup"
	"cephfs-tiering/internal/control"
	"cephfs-tiering/internal/membership"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/store"
)

const gatewayTTL = 6 * time.Second

// GatewayStatus is one gateway's latest heartbeat from the shared store.
type GatewayStatus struct {
	ID       string `json:"id"`
	Live     bool   `json:"live"`
	Self     bool   `json:"self,omitempty"`
	Active   int    `json:"active"`
	MaxTasks int    `json:"max_tasks"`
	Demand   int    `json:"demand"`
	AgeMs    int64  `json:"age_ms"`
}

// FileItem is one active or failed file record surfaced on the dashboard.
type FileItem struct {
	Path     string `json:"path"`
	Vol      int    `json:"vol"`
	Size     int64  `json:"size"`
	Target   string `json:"target"`
	State    string `json:"state"`
	Owner    string `json:"owner,omitempty"`
	Attempts int    `json:"attempts,omitempty"`
	Error    string `json:"error,omitempty"`
}

// VolStats is the tiering population for one CephFS mount index.
// Migration and recall are counted apart, including files still queued.
type VolStats struct {
	Queued       int   `json:"queued"`
	Running      int   `json:"running"`
	Executed     int   `json:"executed"`
	Failed       int   `json:"failed"`
	Bytes        int64 `json:"bytes"`
	Migrate      int   `json:"migrate"`
	MigrateBytes int64 `json:"migrate_bytes"`
	Recall       int   `json:"recall"`
	RecallBytes  int64 `json:"recall_bytes"`
}

// QueueHop is files waiting to move from one tier to another.
type QueueHop struct {
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

// Queue splits the waiting files by the tier they leave and the tier they join.
// A recall with no destination is counted with tape to warm.
type Queue struct {
	HotToWarm  QueueHop `json:"hot_to_warm"`
	WarmToHot  QueueHop `json:"warm_to_hot"`
	DiskToTape QueueHop `json:"disk_to_tape"`
	TapeToHot  QueueHop `json:"tape_to_hot"`
	TapeToWarm QueueHop `json:"tape_to_warm"`
}

// Tiering is the current population of file records in the shared store.
type Tiering struct {
	Queued       int              `json:"queued"`
	Running      int              `json:"running"`
	Executed     int              `json:"executed"`
	Failed       int              `json:"failed"`
	Skipped      int              `json:"skipped"`
	BytesWait    int64            `json:"bytes_queued"`
	BytesDone    int64            `json:"bytes_executed"`
	Migrate      int              `json:"migrate"`
	MigrateBytes int64            `json:"migrate_bytes"`
	Recall       int              `json:"recall"`
	RecallBytes  int64            `json:"recall_bytes"`
	Queue        Queue            `json:"queue"`
	ByState      map[string]int   `json:"by_state,omitempty"`
	ByVol        map[int]VolStats `json:"by_vol,omitempty"`
	Active       []FileItem       `json:"active,omitempty"`
	Errors       []FileItem       `json:"errors,omitempty"`
}

// RunningBackup is one tree whose lease says a backup is in progress.
// Started is unix seconds. Progress is the latest hpack or hmerge line.
type RunningBackup struct {
	Path     string `json:"path"`
	Owner    string `json:"owner"`
	Kind     string `json:"kind"`
	Progress string `json:"progress,omitempty"`
	Started  int64  `json:"started,omitempty"`
}

// FailedBackup is one tree whose latest attempt failed and is not running now.
type FailedBackup struct {
	Path  string `json:"path"`
	Owner string `json:"owner"`
	Kind  string `json:"kind"`
	Error string `json:"error"`
}

// Backups is the current backup records in the shared store.
// FullDue counts trees that still have no full archive and are not running.
// IncrDue counts trees due for an incremental, including a failed attempt
// that is waiting out its retry. A running tree is counted only as running.
type Backups struct {
	Trees       int             `json:"trees"`
	Running     int             `json:"running"`
	Full        int             `json:"full"`
	Incr        int             `json:"incremental"`
	Merging     int             `json:"merging"`
	FullDue     int             `json:"full_due"`
	IncrDue     int             `json:"incremental_due"`
	Failed      int             `json:"failed"`
	FullBytes   int64           `json:"full_bytes"`
	IncrBytes   int64           `json:"incremental_bytes"`
	TreeBytes   int64           `json:"tree_bytes"`
	BackupBytes int64           `json:"backup_bytes"`
	Files       int64           `json:"files"`
	SquashFiles int64           `json:"squash_files"`
	ZipFiles    int64           `json:"zip_files"`
	Keep        int             `json:"keep"`
	Rows        []string        `json:"rows,omitempty"`
	Marks       []BackupMark    `json:"marks,omitempty"`
	Active      []RunningBackup `json:"active"`
	Failures    []FailedBackup  `json:"failures"`
}

// BackupMark is one archive or failed attempt on the retention map.
// At is unix seconds. Kind is full, incremental, or failed.
type BackupMark struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
	At   int64  `json:"at"`
}

// ControlStatus is the cluster pause, the same document on every gateway.
// At is RFC3339 in UTC. By is the gateway that last changed that switch.
type ControlStatus struct {
	TierPaused   bool   `json:"tier_paused"`
	TierBy       string `json:"tier_by,omitempty"`
	TierAt       string `json:"tier_at,omitempty"`
	BackupPaused bool   `json:"backup_paused"`
	BackupBy     string `json:"backup_by,omitempty"`
	BackupAt     string `json:"backup_at,omitempty"`
}

// View is one dashboard sample.
type View struct {
	Node           string          `json:"node"`
	Gateways       int             `json:"gateways"`
	GatewayList    []GatewayStatus `json:"gateway_list,omitempty"`
	Now            time.Time       `json:"now"`
	Control        ControlStatus   `json:"control"`
	Tiering        Tiering         `json:"tiering"`
	Timeline       []Point         `json:"timeline"`
	Backup         Backups         `json:"backup"`
	BackupTimeline []Point         `json:"backup_timeline"`
}

// ControlView formats a pause document for the page.
func ControlView(s control.State) ControlStatus {
	return ControlStatus{
		TierPaused:   s.TierPaused,
		TierBy:       s.TierBy,
		TierAt:       rfc3339(s.TierAt),
		BackupPaused: s.BackupPaused,
		BackupBy:     s.BackupBy,
		BackupAt:     rfc3339(s.BackupAt),
	}
}

func rfc3339(ns int64) string {
	if ns == 0 {
		return ""
	}
	return time.Unix(0, ns).UTC().Format(time.RFC3339)
}

// Snapshot reads the shared store. Counts and both timelines include every gateway.
func Snapshot(ctx context.Context, node string, st store.Store) (View, error) {
	now := time.Now()
	tier, back, err := ClusterTimeline(ctx, st, now)
	if err != nil {
		return View{}, err
	}
	ctrl, err := control.Load(ctx, st)
	if err != nil {
		return View{}, err
	}
	view := View{
		Node: node, Now: now,
		Control:  ControlView(ctrl),
		Timeline: tier, BackupTimeline: back,
		Tiering: Tiering{
			ByState: map[string]int{},
			ByVol:   map[int]VolStats{},
		},
	}
	gws, err := st.List(ctx, "gw.")
	if err != nil {
		return view, err
	}
	var beats []membership.Beat
	for _, kv := range gws {
		var beat membership.Beat
		if json.Unmarshal(kv.Value, &beat) == nil && beat.ID != "" {
			beats = append(beats, beat)
		}
	}
	view.Gateways = len(membership.Live(beats, now, gatewayTTL))
	sort.Slice(beats, func(i, j int) bool { return beats[i].ID < beats[j].ID })
	for _, b := range beats {
		age := time.Duration(0)
		if b.At > 0 {
			age = now.Sub(time.Unix(0, b.At))
			if age < 0 {
				age = 0
			}
		}
		live := b.At > 0 && age <= gatewayTTL
		view.GatewayList = append(view.GatewayList, GatewayStatus{
			ID:       b.ID,
			Live:     live,
			Self:     b.ID == node,
			Active:   b.Active,
			MaxTasks: b.MaxTasks,
			Demand:   b.Demand,
			AgeMs:    age.Milliseconds(),
		})
	}

	files, err := st.List(ctx, "file.")
	if err != nil {
		return view, err
	}
	var active, failed []FileItem
	for _, kv := range files {
		rec, err := record.Unmarshal(kv.Value)
		if err != nil {
			continue
		}
		view.Tiering.ByState[string(rec.State)]++
		vs := view.Tiering.ByVol[rec.Vol]
		recall := rec.State == record.StateRecall || rec.ToRecall() || rec.Recalled
		switch rec.State {
		case record.StateHot, record.StatePromote, record.StateArchive, record.StateRecall:
			view.Tiering.Queued++
			view.Tiering.BytesWait += rec.Size
			vs.Queued++
			addQueue(&view.Tiering.Queue, rec)
		case record.StateClaimed, record.StateMigrating:
			view.Tiering.Running++
			view.Tiering.BytesWait += rec.Size
			vs.Running++
			active = append(active, fileItem(rec))
		case record.StateCold, record.StatePromoted, record.StateArchived:
			view.Tiering.Executed++
			view.Tiering.BytesDone += rec.Size
			vs.Executed++
			vs.Bytes += rec.Size
		case record.StateError:
			view.Tiering.Failed++
			vs.Failed++
			failed = append(failed, fileItem(rec))
		case record.StateSkipped:
			view.Tiering.Skipped++
		}
		if rec.State != record.StateError && rec.State != record.StateSkipped && rec.State != "" {
			if recall {
				view.Tiering.Recall++
				view.Tiering.RecallBytes += rec.Size
				vs.Recall++
				vs.RecallBytes += rec.Size
			} else {
				view.Tiering.Migrate++
				view.Tiering.MigrateBytes += rec.Size
				vs.Migrate++
				vs.MigrateBytes += rec.Size
			}
		}
		view.Tiering.ByVol[rec.Vol] = vs
	}
	sort.Slice(active, func(i, j int) bool { return active[i].Path < active[j].Path })
	if len(active) > 15 {
		active = active[:15]
	}
	view.Tiering.Active = active

	sort.Slice(failed, func(i, j int) bool { return failed[i].Path < failed[j].Path })
	if len(failed) > 15 {
		failed = failed[:15]
	}
	view.Tiering.Errors = failed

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
		view.Backup.Rows = append(view.Backup.Rows, st.Path)
		view.Backup.Marks = append(view.Backup.Marks, backupMarks(st)...)
		if st.Base != "" {
			view.Backup.Full++
			view.Backup.FullBytes += st.BaseBytes
		}
		for _, g := range st.Gens {
			if g.Bytes > 0 {
				view.Backup.FullBytes += g.Bytes
			}
		}
		if st.Incr != "" || len(st.Incrs) > 0 {
			view.Backup.Incr++
			view.Backup.IncrBytes += backup.IncrementalTotal(st)
		}
		if st.TreeBytes > 0 {
			view.Backup.TreeBytes += st.TreeBytes
		}
		view.Backup.BackupBytes += backup.StoredCompressed(st)
		view.Backup.Files += positiveCount(st.BaseFiles) + positiveCount(st.IncrFiles)
		view.Backup.SquashFiles += positiveCount(st.BaseSquash) + positiveCount(st.IncrSquash)
		view.Backup.ZipFiles += positiveCount(st.BaseZipFiles) + positiveCount(st.IncrZipFiles)
		if st.PendingMerge {
			view.Backup.Merging++
		}
		running := st.BusyUntil > now.UnixNano()
		if running {
			view.Backup.Running++
			view.Backup.Active = append(view.Backup.Active, RunningBackup{
				Path: st.Path, Owner: st.Owner, Kind: backupKind(st),
				Progress: st.Progress, Started: startedSeconds(st.Started),
			})
		} else if st.LastError != "" {
			view.Backup.Failed++
			view.Backup.Failures = append(view.Backup.Failures, FailedBackup{
				Path: st.Path, Owner: st.Owner, Kind: backupKind(st), Error: st.LastError,
			})
		}
		if !running {
			switch {
			case st.Base == "":
				view.Backup.FullDue++
			case !st.PendingMerge && (st.NextRun <= now.UnixNano() || st.LastError != ""):
				view.Backup.IncrDue++
			}
		}
	}
	sort.Slice(view.Backup.Active, func(i, j int) bool { return view.Backup.Active[i].Path < view.Backup.Active[j].Path })
	if len(view.Backup.Active) > 12 {
		view.Backup.Active = view.Backup.Active[:12]
	}
	sort.Slice(view.Backup.Failures, func(i, j int) bool { return view.Backup.Failures[i].Path < view.Backup.Failures[j].Path })
	sort.Strings(view.Backup.Rows)
	return view, nil
}

func backupMarks(st backup.State) []BackupMark {
	var out []BackupMark
	add := func(name, kind string) {
		when, ok := backup.When(name)
		if !ok {
			return
		}
		out = append(out, BackupMark{Path: st.Path, Kind: kind, At: when.Unix()})
	}
	add(st.Base, "full")
	for _, g := range st.Gens {
		add(g.Name, "full")
	}
	seen := map[string]bool{}
	for _, s := range st.Incrs {
		add(s.Name, "incremental")
		seen[s.Name] = true
	}
	if st.Incr != "" && !seen[st.Incr] {
		add(st.Incr, "incremental")
	}
	if st.LastError != "" && st.FailedAt > 0 {
		out = append(out, BackupMark{Path: st.Path, Kind: "failed", At: st.FailedAt / int64(time.Second)})
	}
	return out
}

func addQueue(q *Queue, rec record.File) {
	hop := &q.HotToWarm
	switch rec.State {
	case record.StatePromote:
		hop = &q.WarmToHot
	case record.StateArchive:
		hop = &q.DiskToTape
	case record.StateRecall:
		if rec.RecallTo == "performance" {
			hop = &q.TapeToHot
		} else {
			hop = &q.TapeToWarm
		}
	}
	hop.Files++
	hop.Bytes += rec.Size
}

func fileItem(rec record.File) FileItem {
	target := rec.Target
	if target == "" {
		target = record.TargetCold
	}
	if target == record.TargetRecall && rec.RecallTo != "" {
		target = "recall → " + rec.RecallTo
	}
	return FileItem{
		Path:     rec.Path,
		Vol:      rec.Vol,
		Size:     rec.Size,
		Target:   target,
		State:    string(rec.State),
		Owner:    rec.Owner,
		Attempts: rec.Attempts,
		Error:    rec.LastError,
	}
}

func positiveCount(n int64) int64 {
	if n > 0 {
		return n
	}
	return 0
}

func startedSeconds(ns int64) int64 {
	if ns <= 0 {
		return 0
	}
	return ns / int64(time.Second)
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
