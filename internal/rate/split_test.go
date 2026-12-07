package rate

import "testing"

func TestSplit(t *testing.T) {
	cases := []struct {
		name   string
		global int64
		caps   []int64
		want   []int64
	}{
		{name: "even", global: 10, caps: []int64{0, 0, 0}, want: []int64{4, 3, 3}},
		{name: "remainder one each", global: 2, caps: []int64{0, 0, 0}, want: []int64{1, 1, 0}},
		{name: "local clip redistributes", global: 1000, caps: []int64{100, 10000, 10000}, want: []int64{100, 450, 450}},
		{name: "all clipped", global: 100, caps: []int64{10, 10, 10}, want: []int64{10, 10, 10}},
		{name: "mixed clip", global: 10, caps: []int64{3, 3, 100}, want: []int64{3, 3, 4}},
		{name: "unlimited global", global: 0, caps: []int64{100, 50}, want: []int64{100, 50}},
		{name: "both unlimited", global: 0, caps: []int64{0, 0}, want: []int64{0, 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Split(tc.global, tc.caps)
			if len(got) != len(tc.want) {
				t.Fatalf("len %d", len(got))
			}
			var sum int64
			for i := range got {
				sum += got[i]
				if got[i] != tc.want[i] {
					t.Fatalf("slot %d: got %d want %d (full %v)", i, got[i], tc.want[i], got)
				}
			}
			if tc.global > 0 {
				capped := true
				var capSum int64
				for _, c := range tc.caps {
					if c <= 0 {
						capped = false
						break
					}
					capSum += c
				}
				if capped && capSum < tc.global {
					if sum != capSum {
						t.Fatalf("sum %d want cap sum %d", sum, capSum)
					}
				} else if sum != tc.global {
					t.Fatalf("sum %d want %d", sum, tc.global)
				}
			}
		})
	}
}

func TestEffectiveDemandAndLoss(t *testing.T) {
	nodes := []Node{
		{ID: "a", LocalBps: 0, GlobalBps: 1000, Demand: 1},
		{ID: "b", LocalBps: 0, GlobalBps: 1000, Demand: 0},
		{ID: "c", LocalBps: 100, GlobalBps: 900, Demand: 1},
	}
	// Strictest global is 900. Only a and c have demand.
	// Equal share of 900 is 450/450, c is clipped to 100, so a receives 800.
	abps, _ := Effective("a", nodes)
	bbps, _ := Effective("b", nodes)
	cbps, _ := Effective("c", nodes)
	if abps != 800 || bbps != 0 || cbps != 100 {
		t.Fatalf("shares a=%d b=%d c=%d", abps, bbps, cbps)
	}

	// A dead gateway is simply absent. The survivor gets the whole budget.
	alone, _ := Effective("a", []Node{{ID: "a", GlobalBps: 1000, Demand: 1}})
	if alone != 1000 {
		t.Fatalf("alone %d", alone)
	}
}
