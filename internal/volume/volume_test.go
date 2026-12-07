package volume

import "testing"

func TestPlaceRewritesALetterBindOntoTheCephFSMount(t *testing.T) {
	table := []Entry{
		{Dev: 100, Root: "/", Point: "/ceph/fs1"},
		{Dev: 100, Root: "/a", Point: "/cern/home/a"},
		{Dev: 200, Root: "/", Point: "/ceph/fs2"},
		{Dev: 200, Root: "/b", Point: "/cern/home/b"},
	}
	got, err := Place("/cern/home/a/alice/file", []string{"/ceph/fs1", "/ceph/fs2"}, table)
	if err != nil {
		t.Fatal(err)
	}
	if got != "/ceph/fs1/a/alice/file" {
		t.Fatalf("got %s", got)
	}
	got, err = Place("/cern/home/b/bob/file", []string{"/ceph/fs1", "/ceph/fs2"}, table)
	if err != nil {
		t.Fatal(err)
	}
	if got != "/ceph/fs2/b/bob/file" {
		t.Fatalf("got %s", got)
	}
}

func TestPlaceKeepsAPathAlreadyOnTheCephFSMount(t *testing.T) {
	got, err := Place("/ceph/fs1/a/alice/file", []string{"/ceph/fs1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != "/ceph/fs1/a/alice/file" {
		t.Fatalf("got %s", got)
	}
}

func TestPlaceUsesTheMountedSubtree(t *testing.T) {
	table := []Entry{
		{Dev: 100, Root: "/a", Point: "/ceph/fs1"},
		{Dev: 100, Root: "/a", Point: "/cern/home/a"},
	}
	got, err := Place("/cern/home/a/alice/file", []string{"/ceph/fs1"}, table)
	if err != nil {
		t.Fatal(err)
	}
	if got != "/ceph/fs1/alice/file" {
		t.Fatalf("got %s", got)
	}
}

func TestParseMountInfo(t *testing.T) {
	text := "36 35 98:0 /a /cern/home/a rw,noatime - ceph 1.2.3.4:/ rw\n"
	got := Parse(text)
	if len(got) != 1 {
		t.Fatalf("entries %d", len(got))
	}
	if got[0].Root != "/a" || got[0].Point != "/cern/home/a" {
		t.Fatalf("%+v", got[0])
	}
	if got[0].Dev != linuxDev(98, 0) {
		t.Fatalf("dev %d", got[0].Dev)
	}
}
