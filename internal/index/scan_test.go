package index_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"deedles.dev/tailsync/internal/index"
)

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func openRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	r, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestScanDetectsAddModifyDelete(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "keep.txt", "keep")
	writeFile(t, root, "gone.txt", "gone")
	writeFile(t, root, "change.txt", "v1")

	fixed := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	now := fixed

	idx := index.New()
	// Empty index: all files are adds.
	res, err := idx.Scan(context.Background(), openRoot(t, root), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 3 {
		t.Fatalf("want 3 adds, got %d: %+v", len(res), res)
	}
	for _, c := range res {
		if c.Kind != index.Added {
			t.Fatalf("want Added, got %v for %s", c.Kind, c.Entry.Path)
		}
	}
	idx.Apply(res)

	// Modify change.txt and delete gone.txt on disk.
	writeFile(t, root, "change.txt", "v2-longer")
	if err := os.Remove(filepath.Join(root, "gone.txt")); err != nil {
		t.Fatal(err)
	}
	// Add new file.
	writeFile(t, root, "new.txt", "new")

	later := fixed.Add(time.Hour)
	now = later
	res2, err := idx.Scan(context.Background(), openRoot(t, root), now)
	if err != nil {
		t.Fatal(err)
	}

	kinds := map[string]index.ChangeKind{}
	for _, c := range res2 {
		kinds[c.Entry.Path] = c.Kind
	}
	if kinds["change.txt"] != index.Modified {
		t.Fatalf("change.txt: %v", kinds["change.txt"])
	}
	if kinds["gone.txt"] != index.Deleted {
		t.Fatalf("gone.txt: %v (offline deletion)", kinds["gone.txt"])
	}
	if kinds["new.txt"] != index.Added {
		t.Fatalf("new.txt: %v", kinds["new.txt"])
	}
	if _, ok := kinds["keep.txt"]; ok {
		t.Fatal("keep.txt should be unchanged")
	}

	idx.Apply(res2)
	e, ok := idx.Get("gone.txt")
	if !ok || !e.Deleted {
		t.Fatalf("tombstone missing: %+v", e)
	}
	if !e.DeletedAt.Equal(later) {
		t.Fatalf("deleted_at %v", e.DeletedAt)
	}
}

func TestOfflineDeletionOnlyInIndex(t *testing.T) {
	// Simulate: index has file, disk never had it this run (deleted while offline).
	root := t.TempDir()
	idx := index.New()
	idx.Set(index.Entry{
		Path:      "offline-deleted.txt",
		Size:      10,
		Hash:      "deadbeef",
		ModTime:   time.Now().Add(-time.Hour),
		UpdatedAt: time.Now().Add(-time.Hour),
	})

	res, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 {
		t.Fatalf("changes: %+v", res)
	}
	c := res[0]
	if c.Kind != index.Deleted || c.Entry.Path != "offline-deleted.txt" {
		t.Fatalf("got %+v", c)
	}
	if !c.Entry.Deleted {
		t.Fatal("entry should be tombstone")
	}
}

func TestSkipsTailsyncStateDir(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "ok.txt", "ok")
	writeFile(t, root, ".tailsync/index.json", `{}`)
	writeFile(t, root, ".tailsync-tmp/x", "x")
	writeFile(t, root, ".tailsync-write-deadbeef.tmp", "tmp")

	idx := index.New()
	res, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].Entry.Path != "ok.txt" {
		t.Fatalf("changes: %+v", res)
	}
}

func TestResurrectionFromTombstone(t *testing.T) {
	root := t.TempDir()
	idx := index.New()
	idx.MarkDeleted("back.txt", time.Now().Add(-time.Hour))
	writeFile(t, root, "back.txt", "alive")

	res, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].Kind != index.Added {
		t.Fatalf("want Added resurrection, got %+v", res)
	}
}

func TestScanHashesContent(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "f", "hello")
	res, err := index.New().Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	// sha256("hello")
	want := "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
	if len(res) != 1 || res[0].Entry.Hash != want {
		t.Fatalf("got %+v want hash %s", res, want)
	}
}

func TestModeOnlyChange(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "m.txt", "same")
	idx := index.New()
	res, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	idx.Apply(res)
	p := filepath.Join(root, "m.txt")
	if err := os.Chmod(p, 0o600); err != nil {
		t.Fatal(err)
	}
	// Preserve mtime so hash fast-path still applies; mode still differs.
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	e, _ := idx.Get("m.txt")
	_ = os.Chtimes(p, e.ModTime, e.ModTime)
	_ = fi

	res2, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(res2) != 1 || res2[0].Kind != index.Modified {
		t.Fatalf("want mode Modified, got %+v", res2)
	}
	if res2[0].Entry.Mode != 0o600 {
		t.Fatalf("mode=%o", res2[0].Entry.Mode)
	}
}

func TestMtimeOnlyChange(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "t.txt", "same")
	fixed := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	now := fixed
	idx := index.New()
	res, err := idx.Scan(context.Background(), openRoot(t, root), now)
	if err != nil {
		t.Fatal(err)
	}
	idx.Apply(res)
	prev, ok := idx.Get("t.txt")
	if !ok {
		t.Fatal("missing entry")
	}

	// touch: advance mtime without changing content or mode.
	newMT := prev.ModTime.Add(2 * time.Hour)
	p := filepath.Join(root, "t.txt")
	if err := os.Chtimes(p, newMT, newMT); err != nil {
		t.Fatal(err)
	}

	later := fixed.Add(time.Minute)
	now = later
	res2, err := idx.Scan(context.Background(), openRoot(t, root), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2) != 1 || res2[0].Kind != index.Modified {
		t.Fatalf("want mtime Modified, got %+v", res2)
	}
	c := res2[0].Entry
	if !c.ModTime.Equal(newMT) {
		t.Fatalf("modtime: got %v want %v", c.ModTime, newMT)
	}
	if !c.UpdatedAt.After(prev.UpdatedAt) {
		t.Fatalf("UpdatedAt should advance: prev=%v got=%v", prev.UpdatedAt, c.UpdatedAt)
	}
	if c.Hash != prev.Hash || c.Size != prev.Size {
		t.Fatalf("hash/size should be reused: got hash=%s size=%d want hash=%s size=%d",
			c.Hash, c.Size, prev.Hash, prev.Size)
	}
	if c.Mode != prev.Mode {
		t.Fatalf("mode should be unchanged: got %o want %o", c.Mode, prev.Mode)
	}

	// No-op scan: nothing changed on disk → no changes.
	idx.Apply(res2)
	res3, err := idx.Scan(context.Background(), openRoot(t, root), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(res3) != 0 {
		t.Fatalf("want no changes when nothing changed, got %+v", res3)
	}
}

func TestModeAndMtimeChange(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "both.txt", "same")
	idx := index.New()
	res, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	idx.Apply(res)
	prev, _ := idx.Get("both.txt")

	p := filepath.Join(root, "both.txt")
	if err := os.Chmod(p, 0o600); err != nil {
		t.Fatal(err)
	}
	newMT := prev.ModTime.Add(3 * time.Hour)
	if err := os.Chtimes(p, newMT, newMT); err != nil {
		t.Fatal(err)
	}

	res2, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(res2) != 1 || res2[0].Kind != index.Modified {
		t.Fatalf("want Modified, got %+v", res2)
	}
	c := res2[0].Entry
	if c.Mode != 0o600 {
		t.Fatalf("mode=%o", c.Mode)
	}
	if !c.ModTime.Equal(newMT) {
		t.Fatalf("modtime: got %v want %v", c.ModTime, newMT)
	}
	if c.Hash != prev.Hash {
		t.Fatalf("hash should be reused")
	}
}

func TestScanSkipsSymlinksAndEscapeLinks(t *testing.T) {
	base := t.TempDir()
	rootDir := filepath.Join(base, "sync")
	outside := filepath.Join(base, "out")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, rootDir, "ok.txt", "ok")
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(rootDir, "link")); err != nil {
		t.Fatal(err)
	}

	idx := index.New()
	res, err := idx.Scan(context.Background(), openRoot(t, rootDir), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].Entry.Path != "ok.txt" {
		t.Fatalf("scan should only see regular files, got %+v", res)
	}
}

func TestApplyDoesNotClobberNewer(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "f.txt", "v1")
	idx := index.New()
	res, err := idx.Scan(context.Background(), openRoot(t, root), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	// Peer applied a newer entry before Apply.
	newer := res[0].Entry
	newer.Hash = "peer-newer"
	newer.UpdatedAt = newer.UpdatedAt.Add(time.Hour)
	idx.Set(newer)

	if applied := idx.Apply(res); len(applied) != 0 {
		t.Fatalf("stale scan should not apply, applied=%d", len(applied))
	}
	e, _ := idx.Get("f.txt")
	if e.Hash != "peer-newer" {
		t.Fatalf("got hash %s", e.Hash)
	}
}
