// Package rate divides a cluster-wide conversion budget across live gateways.
package rate

import "sort"

// Node is one gateway's view of the caps it was configured with.
// A zero byte or file cap means that dimension is unlimited.
// Demand is non-zero when the gateway has queued or active work.
type Node struct {
	ID        string
	LocalBps  int64
	LocalFps  int64
	GlobalBps int64
	GlobalFps int64
	Demand    int
}

// Effective returns the byte and file rates this gateway should run at.
//
// The global budget is the smallest non-zero global cap advertised by any
// live gateway, so a stale high value cannot outrun the rest of the cluster.
// That budget is split evenly across gateways that currently have work, then
// clipped by each gateway's local cap. Unused budget from a clipped gateway
// is given to gateways that still have room. When nobody has work the split
// is even across every live gateway, so a new file can start at a fair rate
// before the next heartbeat.
func Effective(self string, nodes []Node) (bps, fps int64) {
	if len(nodes) == 0 {
		return 0, 0
	}
	sorted := append([]Node(nil), nodes...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })

	gb := minPositive(sorted, func(n Node) int64 { return n.GlobalBps })
	gf := minPositive(sorted, func(n Node) int64 { return n.GlobalFps })

	active := 0
	for _, n := range sorted {
		if n.Demand > 0 {
			active++
		}
	}
	var (
		bpsCaps []int64
		fpsCaps []int64
		ids     []string
	)
	for _, n := range sorted {
		if active > 0 && n.Demand == 0 {
			continue
		}
		bpsCaps = append(bpsCaps, n.LocalBps)
		fpsCaps = append(fpsCaps, n.LocalFps)
		ids = append(ids, n.ID)
	}
	bShares := Split(gb, bpsCaps)
	fShares := Split(gf, fpsCaps)
	for i, id := range ids {
		if id == self {
			return bShares[i], fShares[i]
		}
	}
	return 0, 0
}

func minPositive(nodes []Node, get func(Node) int64) int64 {
	var m int64
	for _, n := range nodes {
		v := get(n)
		if v <= 0 {
			continue
		}
		if m == 0 || v < m {
			m = v
		}
	}
	return m
}

// Split divides global across caps. A cap of 0 is unlimited.
// A global of 0 leaves each slot at its own cap (0 stays unlimited).
// Remainder units go to the earlier slots so the result is deterministic.
func Split(global int64, caps []int64) []int64 {
	n := len(caps)
	out := make([]int64, n)
	if n == 0 {
		return out
	}
	if global <= 0 {
		copy(out, caps)
		return out
	}
	active := make([]int, n)
	for i := range active {
		active[i] = i
	}
	remaining := global
	for len(active) > 0 && remaining > 0 {
		share := remaining / int64(len(active))
		rem := remaining % int64(len(active))
		if share == 0 {
			for k := 0; k < len(active) && remaining > 0; k++ {
				i := active[k]
				if caps[i] > 0 && out[i] >= caps[i] {
					continue
				}
				out[i]++
				remaining--
			}
			break
		}
		type grant struct {
			i       int
			extra   int64
			blocked bool
		}
		grants := make([]grant, len(active))
		blocked := 0
		for k, i := range active {
			extra := share
			if int64(k) < rem {
				extra++
			}
			room := extra
			if caps[i] > 0 {
				space := caps[i] - out[i]
				if space < extra {
					if space < 0 {
						space = 0
					}
					room = space
					grants[k] = grant{i: i, extra: room, blocked: true}
					blocked++
					continue
				}
			}
			grants[k] = grant{i: i, extra: extra}
		}
		if blocked == 0 {
			for _, g := range grants {
				out[g.i] += g.extra
				remaining -= g.extra
			}
			break
		}
		next := make([]int, 0, len(active)-blocked)
		for _, g := range grants {
			if g.blocked {
				out[g.i] += g.extra
				remaining -= g.extra
				continue
			}
			next = append(next, g.i)
		}
		active = next
	}
	return out
}
