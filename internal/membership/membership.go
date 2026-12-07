// Package membership tracks which gateways are alive from KV heartbeats.
package membership

import (
	"time"

	"cephfs-tiering/internal/rate"
)

// Beat is the document written to gw.<id> every heartbeat.
type Beat struct {
	ID        string `json:"id"`
	LocalBps  int64  `json:"local_bps"`
	LocalFps  int64  `json:"local_fps"`
	GlobalBps int64  `json:"global_bps"`
	GlobalFps int64  `json:"global_fps"`
	MaxTasks  int    `json:"max_tasks"`
	Demand    int    `json:"demand"`
	Active    int    `json:"active"`
	At        int64  `json:"at"`
}

// Live returns beats whose timestamp is within ttl.
func Live(beats []Beat, now time.Time, ttl time.Duration) []Beat {
	var out []Beat
	for _, b := range beats {
		if b.ID == "" || b.At == 0 {
			continue
		}
		age := now.Sub(time.Unix(0, b.At))
		if age > ttl {
			continue
		}
		out = append(out, b)
	}
	return out
}

// Nodes converts live beats into the rate package's input.
func Nodes(beats []Beat) []rate.Node {
	out := make([]rate.Node, len(beats))
	for i, b := range beats {
		out[i] = rate.Node{
			ID:        b.ID,
			LocalBps:  b.LocalBps,
			LocalFps:  b.LocalFps,
			GlobalBps: b.GlobalBps,
			GlobalFps: b.GlobalFps,
			Demand:    b.Demand,
		}
	}
	return out
}
