package index

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"time"
)

// ChangeKind classifies a local filesystem change relative to the index.
type ChangeKind string

const (
	Added    ChangeKind = "added"
	Modified ChangeKind = "modified"
	Deleted  ChangeKind = "deleted"
)

// Change is one path-level difference between disk and index.
type Change struct {
	Kind  ChangeKind
	Entry Entry
}

// Scan walks root and returns how disk differs from the index, without
// mutating it. now stamps UpdatedAt and DeletedAt.
//
// Only regular files are synchronized; empty directories, symlinks, and
// special files are skipped. A live entry's hash is reused when size and
// mtime still match, so a rewrite that preserves mtime goes unnoticed until
// some other metadata changes.
func (idx *Index) Scan(ctx context.Context, root *os.Root, now time.Time) ([]Change, error) {
	idx.mu.RLock()
	known := maps.Clone(idx.files)
	idx.mu.RUnlock()

	seen := make(map[string]bool)
	var changes []Change
	err := fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if IsReserved(path.Base(rel)) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return fmt.Errorf("stat %s: %w", rel, err)
		}
		seen[rel] = true

		prev, ok := known[rel]
		live := ok && !prev.Deleted
		hash := prev.Hash
		if !live || hash == "" || prev.Size != fi.Size() || !prev.ModTime.Equal(fi.ModTime()) {
			if hash, err = hashFile(ctx, root, rel); err != nil {
				return fmt.Errorf("hash %s: %w", rel, err)
			}
		}
		e := Entry{
			Path:      rel,
			Size:      fi.Size(),
			ModTime:   fi.ModTime(),
			Mode:      fi.Mode().Perm(),
			Hash:      hash,
			UpdatedAt: stampUpdatedAt(now, fi.ModTime(), prev.UpdatedAt),
		}
		switch {
		case !live:
			changes = append(changes, Change{Added, e})
		case prev.Hash != e.Hash || prev.Size != e.Size || prev.Mode != e.Mode || !prev.ModTime.Equal(e.ModTime):
			changes = append(changes, Change{Modified, e})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk sync root: %w", err)
	}

	for p, e := range known {
		if e.Deleted || seen[p] {
			continue
		}
		e.Deleted = true
		e.DeletedAt = now
		e.UpdatedAt = stampUpdatedAt(now, time.Time{}, e.UpdatedAt)
		e.Size = 0
		e.Hash = ""
		changes = append(changes, Change{Deleted, e})
	}
	return changes, nil
}

// Apply stores each change that still wins against the current entry, so a
// peer update that landed after Scan started is not clobbered. It returns
// the applied entries.
func (idx *Index) Apply(changes []Change) []Entry {
	var applied []Entry
	for _, c := range changes {
		if idx.SetIfWins(c.Entry) {
			applied = append(applied, c.Entry)
		}
	}
	return applied
}

// stampUpdatedAt returns max(now, modTime, prev+1ns) so a local change always
// advances past the prior entry, even under mild clock skew.
func stampUpdatedAt(now, modTime, prev time.Time) time.Time {
	t := now
	if modTime.After(t) {
		t = modTime
	}
	if !prev.IsZero() && !t.After(prev) {
		t = prev.Add(time.Nanosecond)
	}
	return t
}

func hashFile(ctx context.Context, root *os.Root, rel string) (string, error) {
	f, err := root.Open(rel)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, ctxReader{ctx, f}); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
