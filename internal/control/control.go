// Package control is the cluster-wide pause for tier transitions and backup.
// One document in the shared store is read by every gateway. A missing
// document means nothing is paused, so the YAML file stays in force.
package control

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"cephfs-tiering/internal/store"
)

// Key is the single KV entry for the whole cluster.
const Key = "control"

// State is the pause overlay. By and At name the gateway that last changed
// that switch, and the time of the change. They stay set after a resume so
// the dashboard can show who cleared the pause.
type State struct {
	TierPaused   bool   `json:"tier_paused"`
	TierBy       string `json:"tier_by,omitempty"`
	TierAt       int64  `json:"tier_at,omitempty"`
	BackupPaused bool   `json:"backup_paused"`
	BackupBy     string `json:"backup_by,omitempty"`
	BackupAt     int64  `json:"backup_at,omitempty"`
}

// Patch sets the switches whose pointers are non-nil. The other switch is
// left as it is, so pausing backup does not resume tier transitions.
type Patch struct {
	TierPaused   *bool
	BackupPaused *bool
}

// Load returns a zero State when the key has not been written yet.
func Load(ctx context.Context, st store.Store) (State, error) {
	raw, _, err := st.Get(ctx, Key)
	if errors.Is(err, store.ErrNotFound) {
		return State{}, nil
	}
	if err != nil {
		return State{}, err
	}
	var s State
	if err := json.Unmarshal(raw, &s); err != nil {
		return State{}, err
	}
	return s, nil
}

// Apply writes a patch. by is the gateway that accepted the change.
// Two writers updating different switches retry on conflict so neither
// update is lost.
func Apply(ctx context.Context, st store.Store, by string, at time.Time, p Patch) (State, error) {
	if p.TierPaused == nil && p.BackupPaused == nil {
		return Load(ctx, st)
	}
	var last error
	for i := 0; i < 5; i++ {
		raw, rev, err := st.Get(ctx, Key)
		var cur State
		missing := errors.Is(err, store.ErrNotFound)
		if err != nil && !missing {
			return State{}, err
		}
		if !missing && len(raw) > 0 {
			if err := json.Unmarshal(raw, &cur); err != nil {
				return State{}, err
			}
		}
		if p.TierPaused != nil {
			cur.TierPaused = *p.TierPaused
			cur.TierBy = by
			cur.TierAt = at.UnixNano()
		}
		if p.BackupPaused != nil {
			cur.BackupPaused = *p.BackupPaused
			cur.BackupBy = by
			cur.BackupAt = at.UnixNano()
		}
		buf, err := json.Marshal(cur)
		if err != nil {
			return State{}, err
		}
		if missing {
			if _, err := st.Create(ctx, Key, buf); err != nil {
				if errors.Is(err, store.ErrConflict) {
					last = err
					continue
				}
				return State{}, err
			}
			return cur, nil
		}
		if _, err := st.CAS(ctx, Key, buf, rev); err != nil {
			if errors.Is(err, store.ErrConflict) {
				last = err
				continue
			}
			return State{}, err
		}
		return cur, nil
	}
	if last == nil {
		last = store.ErrConflict
	}
	return State{}, last
}
