package fsys

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOSDoesNotFollowASymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real")
	link := filepath.Join(dir, "link")
	if err := os.WriteFile(target, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := (OS{}).OpenWrite(link); err == nil {
		t.Fatal("OpenWrite followed the symlink")
	}
	if err := (OS{}).Chmod(link, 0o600); err == nil {
		t.Fatal("Chmod followed the symlink")
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("target mode %o", info.Mode().Perm())
	}
	got, err := os.ReadFile(target)
	if err != nil || string(got) != "keep" {
		t.Fatalf("target %q err %v", got, err)
	}
}
