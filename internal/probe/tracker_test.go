package probe

import "testing"

func TestTrackerNewFile(t *testing.T) {
	tr := NewTracker(true)
	tr.Observe(Event{Op: OpOpen, Dev: 1, Inode: 9, Path: "/mnt/a", Size: 0, Created: true})
	if !tr.IsOpen(1, 9) {
		t.Fatal("expected open")
	}
	c, ok := tr.Observe(Event{Op: OpClose, Dev: 1, Inode: 9, Written: true, Size: 10})
	if !ok || c.Path != "/mnt/a" || c.Size != 10 {
		t.Fatalf("candidate %+v ok %v", c, ok)
	}
	if tr.IsOpen(1, 9) {
		t.Fatal("expected closed")
	}
}

func TestTrackerSkipsRewriteWhenOnlyNew(t *testing.T) {
	tr := NewTracker(true)
	tr.Observe(Event{Op: OpOpen, Dev: 1, Inode: 3, Path: "/mnt/old", Size: 100})
	_, ok := tr.Observe(Event{Op: OpClose, Dev: 1, Inode: 3, Written: true, Size: 120})
	if ok {
		t.Fatal("rewrite of an existing file should not be queued")
	}
}

func TestTrackerRewriteWhenAllowed(t *testing.T) {
	tr := NewTracker(false)
	tr.Observe(Event{Op: OpOpen, Dev: 1, Inode: 3, Path: "/mnt/old", Size: 100})
	_, ok := tr.Observe(Event{Op: OpClose, Dev: 1, Inode: 3, Written: true, Size: 120})
	if !ok {
		t.Fatal("expected candidate")
	}
}

func TestTrackerIgnoresUnbalancedClose(t *testing.T) {
	tr := NewTracker(false)
	_, ok := tr.Observe(Event{Op: OpClose, Dev: 1, Inode: 4, Path: "/mnt/x", Written: true})
	if ok {
		t.Fatal("close without an open is not a candidate")
	}
}
