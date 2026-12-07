package membership

import (
	"testing"
	"time"
)

func TestLiveDropsExpired(t *testing.T) {
	now := time.Unix(1_000, 0)
	beats := []Beat{
		{ID: "a", At: now.UnixNano()},
		{ID: "b", At: now.Add(-10 * time.Second).UnixNano()},
	}
	got := Live(beats, now, 6*time.Second)
	if len(got) != 1 || got[0].ID != "a" {
		t.Fatalf("got %+v", got)
	}
}
