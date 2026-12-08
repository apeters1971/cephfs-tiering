package policy

import (
	"strings"
	"testing"
	"time"
)

func TestMatchExtensionsAndSize(t *testing.T) {
	s := Set{Hot: []string{".tmp", "SWP"}, Cold: []string{".dat", ".tar.gz"}, MinBytes: 100}
	now := time.Unix(1_000_000, 0)
	if s.Match(Meta{Name: "a.TMP", Size: 1000}, now) {
		t.Fatal("hot extension")
	}
	if s.Match(Meta{Name: "a.dat", Size: 99}, now) {
		t.Fatal("under size")
	}
	if s.Match(Meta{Name: "a.txt", Size: 1000}, now) {
		t.Fatal("not on the cold list")
	}
	if !s.Match(Meta{Name: "a.DAT", Size: 100}, now) {
		t.Fatal("dat should match")
	}
	if !s.Match(Meta{Name: "a.tar.gz", Size: 100}, now) {
		t.Fatal("compound suffix should match")
	}
	if s.Match(Meta{Name: "notes", Size: 100}, now) {
		t.Fatal("no extension is not on the allow-list")
	}
}

func TestMatchAgeIsOr(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	s := Set{MinBytes: 1, AccessAge: 10 * 24 * time.Hour, ModifyAge: 30 * 24 * time.Hour}
	oldAccess := now.Add(-11 * 24 * time.Hour)
	oldModify := now.Add(-31 * 24 * time.Hour)
	fresh := now.Add(-time.Hour)
	if !s.Match(Meta{Name: "a", Size: 1, Access: oldAccess, Modify: fresh}, now) {
		t.Fatal("old atime should qualify")
	}
	if !s.Match(Meta{Name: "a", Size: 1, Access: fresh, Modify: oldModify}, now) {
		t.Fatal("old mtime should qualify")
	}
	if s.Match(Meta{Name: "a", Size: 1, Access: fresh, Modify: fresh}, now) {
		t.Fatal("recent file")
	}
	if s.Match(Meta{Name: "a", Size: 1, Modify: fresh}, now) {
		t.Fatal("unknown atime does not make a recent file old")
	}
}

func TestMatchWithoutAgeUsesNameAndSize(t *testing.T) {
	s := Set{MinBytes: 10}
	if !s.Match(Meta{Name: "a.bin", Size: 10}, time.Now()) {
		t.Fatal("size and name are enough when no age is set")
	}
}

func TestMatchSubtree(t *testing.T) {
	s := Set{Prefixes: []string{"a/alice", "/a/alice/"}, MinBytes: 1}
	now := time.Unix(1_000_000, 0)
	if !s.Match(Meta{Name: "f", Path: "a/alice/f", Size: 1}, now) {
		t.Fatal("file inside the subtree")
	}
	if s.Match(Meta{Name: "f", Path: "a/alice2/f", Size: 1}, now) {
		t.Fatal("a neighboring directory is not the subtree")
	}
	if s.Match(Meta{Name: "f", Path: "b/bob/f", Size: 1}, now) {
		t.Fatal("outside the subtree")
	}
	root := Set{Prefixes: []string{"/"}, MinBytes: 1}
	if !root.Match(Meta{Name: "f", Path: "b/bob/f", Size: 1}, now) {
		t.Fatal("/ is the whole mount")
	}
	norm, err := Prefixes([]string{"/a/alice/", "a/alice"})
	if err != nil || len(norm) != 1 || norm[0] != "a/alice" {
		t.Fatalf("normalized %v %v", norm, err)
	}
	if (Set{Prefixes: norm}).Stamp(false) == (Set{}).Stamp(false) {
		t.Fatal("a subtree change must change the scan stamp")
	}
	whole, err := Prefixes([]string{"/", "a/alice"})
	if err != nil || len(whole) != 0 {
		t.Fatalf("root prefix %v %v", whole, err)
	}
	if (Set{Prefixes: whole}).Stamp(false) != (Set{}).Stamp(false) {
		t.Fatal("/ is the default subtree")
	}
	if _, err := Prefixes([]string{"../x"}); err == nil {
		t.Fatal("a prefix must stay on the mount")
	}
	long := strings.Repeat("a", MaxPrefix+1)
	if _, err := Prefixes([]string{long}); err == nil {
		t.Fatal("prefix longer than 256 bytes")
	}
}

func TestFullBoundary(t *testing.T) {
	if !Full(1000, 100, 90) {
		t.Fatal("90 percent is full")
	}
	if Full(1000, 101, 90) {
		t.Fatal("89.9 percent is under the threshold")
	}
	if Full(1000, 0, 0) {
		t.Fatal("percent 0 disables the trigger")
	}
	if Full(0, 0, 90) {
		t.Fatal("unknown capacity")
	}
}

func TestCorrectRestoresThePolicyTier(t *testing.T) {
	if toHot, ok := Correct(true, false, false, true); ok != true || toHot {
		t.Fatalf("demote toHot=%v ok=%v", toHot, ok)
	}
	if _, ok := Correct(true, true, false, true); ok {
		t.Fatal("already cold")
	}
	if _, ok := Correct(false, false, false, true); ok {
		t.Fatal("already hot")
	}
	toHot, ok := Correct(false, true, false, true)
	if !ok || !toHot {
		t.Fatal("cold file that the policy wants hot should be promoted")
	}
	if _, ok := Correct(false, true, true, true); ok {
		t.Fatal("fullness holds cold files")
	}
	if _, ok := Correct(false, true, false, false); ok {
		t.Fatal("promotion needs a hot pool")
	}
}

func TestStampChangesWithFullness(t *testing.T) {
	s := Set{MinBytes: 10, AccessAge: time.Hour}
	if s.Stamp(false) == s.Stamp(true) {
		t.Fatal("fullness must invalidate scan cursors")
	}
	s.Reconcile = true
	if s.Stamp(false) == (Set{MinBytes: 10, AccessAge: time.Hour}).Stamp(false) {
		t.Fatal("reconcile must invalidate scan cursors")
	}
}
