package index

import (
	"crypto/rand"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// IsReserved reports whether a path component is reserved for tailsync
// state. Scan skips it, and peer paths that contain it are rejected so the
// default state directory (Dir/.tailsync) cannot be targeted.
func IsReserved(name string) bool {
	return name == ".tailsync" || strings.HasPrefix(name, ".tailsync-")
}

// CleanRel validates a slash-separated path relative to the sync root and
// returns its cleaned form, for use as an index key and [os.Root] name. It
// rejects empty, absolute, non-local, and "." paths and reserved components.
func CleanRel(rel string) (string, error) {
	rel = filepath.ToSlash(strings.TrimSpace(rel))
	cleaned := path.Clean(rel)
	if rel == "" || strings.HasPrefix(rel, "/") || cleaned == "." ||
		!fs.ValidPath(cleaned) || !filepath.IsLocal(filepath.FromSlash(cleaned)) {
		return "", fmt.Errorf("invalid path %q", rel)
	}
	for part := range strings.SplitSeq(cleaned, "/") {
		if IsReserved(part) {
			return "", fmt.Errorf("reserved path %q", rel)
		}
	}
	return cleaned, nil
}

// WriteFile atomically writes data to name under root (temp file, then
// rename), creating parent directories. mode applies to the final file.
func WriteFile(root *os.Root, name string, data []byte, mode os.FileMode) (err error) {
	name = path.Clean(filepath.ToSlash(name))
	if name == "." || !filepath.IsLocal(filepath.FromSlash(name)) {
		return fmt.Errorf("invalid path %q", name)
	}
	dir := path.Dir(name)
	if err := root.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	tmp := path.Join(dir, ".tailsync-write-"+rand.Text())
	f, err := root.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create temp: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = root.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("write temp: %w", err)
	}
	if err := f.Chmod(mode); err != nil {
		return fmt.Errorf("chmod temp: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync temp: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close temp: %w", err)
	}
	if err := root.Rename(tmp, name); err != nil {
		return fmt.Errorf("rename temp to %s: %w", name, err)
	}
	return nil
}
