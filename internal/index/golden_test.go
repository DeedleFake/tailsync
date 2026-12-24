package index_test

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"deedles.dev/tailsync/internal/index"
)

var update = flag.Bool("update", false, "rewrite golden files")

func TestDiskFormatGolden(t *testing.T) {
	at := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	path := filepath.Join(t.TempDir(), "state", "index.json")
	idx, err := index.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	idx.Set(index.Entry{Path: "a/b.txt", Size: 5, Hash: "abc", ModTime: at, Mode: 0o640, UpdatedAt: at})
	idx.MarkDeleted("gone", at)
	if err := idx.Save(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o644 {
		t.Fatalf("index file mode: %v %v", fi.Mode(), err)
	}
	const golden = "testdata/index.golden.json"
	if *update {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(golden, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("index disk format changed:\n%s", got)
	}

	loaded, err := index.Load(golden)
	if err != nil {
		t.Fatal(err)
	}
	if e, ok := loaded.Get("gone"); !ok || !e.Deleted || !e.DeletedAt.Equal(at) {
		t.Fatalf("tombstone: %+v", e)
	}
	if e, ok := loaded.Get("a/b.txt"); !ok || e.Hash != "abc" || e.Mode != 0o640 {
		t.Fatalf("live: %+v", e)
	}
}
