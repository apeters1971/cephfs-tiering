package control

import (
	"context"
	"testing"
	"time"

	"cephfs-tiering/internal/store/memstore"
)

func TestMissingDocumentIsNotPaused(t *testing.T) {
	st, err := Load(context.Background(), memstore.New())
	if err != nil {
		t.Fatal(err)
	}
	if st.TierPaused || st.BackupPaused || st.TierBy != "" || st.BackupBy != "" {
		t.Fatalf("%+v", st)
	}
}

func TestApplyKeepsTheOtherSwitch(t *testing.T) {
	ctx := context.Background()
	st := memstore.New()
	on := true
	off := false
	at := time.Unix(100, 0)
	got, err := Apply(ctx, st, "gw-1", at, Patch{TierPaused: &on})
	if err != nil {
		t.Fatal(err)
	}
	if !got.TierPaused || got.TierBy != "gw-1" || got.TierAt != at.UnixNano() || got.BackupPaused {
		t.Fatalf("tier %+v", got)
	}
	got, err = Apply(ctx, st, "gw-2", at.Add(time.Second), Patch{BackupPaused: &on})
	if err != nil {
		t.Fatal(err)
	}
	if !got.TierPaused || got.TierBy != "gw-1" || !got.BackupPaused || got.BackupBy != "gw-2" {
		t.Fatalf("both %+v", got)
	}
	got, err = Apply(ctx, st, "gw-3", at.Add(2*time.Second), Patch{TierPaused: &off})
	if err != nil {
		t.Fatal(err)
	}
	if got.TierPaused || got.TierBy != "gw-3" || !got.BackupPaused || got.BackupBy != "gw-2" {
		t.Fatalf("resumed %+v", got)
	}
	loaded, err := Load(ctx, st)
	if err != nil {
		t.Fatal(err)
	}
	if loaded != got {
		t.Fatalf("loaded %+v want %+v", loaded, got)
	}
}
