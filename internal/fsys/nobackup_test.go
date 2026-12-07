package fsys

import "testing"

func TestEnsureNoBackupCreatesTheMarker(t *testing.T) {
	fs := NewMem()
	if err := fs.EnsureNoBackup("/mnt/.tiering"); err != nil {
		t.Fatal(err)
	}
	info, err := fs.Stat("/mnt/.tiering/.nobackup")
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode.IsDir() {
		t.Fatal("marker is a directory")
	}
	names, err := fs.ListDir("/mnt/.tiering")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, name := range names {
		if name == ".nobackup" {
			found = true
		}
	}
	if !found {
		t.Fatalf("names %v", names)
	}
}
