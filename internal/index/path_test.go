package index_test

import (
	"testing"

	"deedles.dev/tailsync/internal/index"
)

func TestIsReserved(t *testing.T) {
	if !index.IsReserved(".tailsync") {
		t.Fatal("want .tailsync reserved")
	}
	if !index.IsReserved(".tailsync-tmp") {
		t.Fatal("want .tailsync- prefix reserved")
	}
	if index.IsReserved("tailsync") {
		t.Fatal("tailsync alone is not reserved")
	}
	if index.IsReserved("foo") {
		t.Fatal("foo is not reserved")
	}
}

func TestCleanRel(t *testing.T) {
	ok := []string{"a.txt", "foo/bar.txt", "foo..bar.txt", "dir/file..txt"}
	for _, p := range ok {
		got, err := index.CleanRel(p)
		if err != nil {
			t.Fatalf("CleanRel(%q): %v", p, err)
		}
		if got == "" {
			t.Fatalf("empty for %q", p)
		}
	}

	bad := []string{
		"", "/etc/passwd", "..", "../x", "a/../../etc/passwd", "a/../..", ".", "foo/../../../x",
		".tailsync", ".tailsync/index.json", "foo/.tailsync/x", ".tailsync-tmp/x",
	}
	for _, p := range bad {
		if _, err := index.CleanRel(p); err == nil {
			t.Fatalf("CleanRel(%q) should fail", p)
		}
	}
}
