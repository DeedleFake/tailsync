package index

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

const Version = 1

// Entry describes a known file (or a deletion tombstone). It is also the
// manifest entry exchanged with peers, so its JSON shape is wire format.
type Entry struct {
	Path    string      `json:"path"`
	Size    int64       `json:"size"`
	ModTime time.Time   `json:"mod_time"`
	Mode    os.FileMode `json:"mode"`
	// Hash is the hex SHA-256 of the contents (empty for tombstones).
	Hash      string    `json:"hash,omitempty"`
	Deleted   bool      `json:"deleted,omitempty"`
	DeletedAt time.Time `json:"deleted_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Index struct {
	mu      sync.RWMutex
	version int
	files   map[string]Entry
	path    string
}

type diskFormat struct {
	Version int              `json:"version"`
	Files   map[string]Entry `json:"files"`
}

func New() *Index {
	return &Index{version: Version, files: make(map[string]Entry)}
}

func Load(path string) (*Index, error) {
	idx := New()
	idx.path = path
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return idx, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read index %s: %w", path, err)
	}
	var df diskFormat
	if err := json.Unmarshal(data, &df); err != nil {
		return nil, fmt.Errorf("decode index %s: %w", path, err)
	}
	if df.Version != 0 {
		idx.version = df.Version
	}
	for p, e := range df.Files {
		if e.Path == "" {
			e.Path = p
		}
		idx.files[p] = e
	}
	return idx, nil
}

func (idx *Index) Save() error {
	idx.mu.RLock()
	path := idx.path
	df := diskFormat{Version: idx.version, Files: maps.Clone(idx.files)}
	idx.mu.RUnlock()
	if path == "" {
		return fmt.Errorf("index has no path")
	}
	data, err := json.MarshalIndent(df, "", "  ")
	if err != nil {
		return fmt.Errorf("encode index: %w", err)
	}
	if err := writeFileAt(path, append(data, '\n')); err != nil {
		return fmt.Errorf("write index: %w", err)
	}
	return nil
}

func writeFileAt(name string, data []byte) error {
	dir := filepath.Dir(name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return WriteFile(root, filepath.Base(name), data, 0o644)
}

func (idx *Index) Get(path string) (Entry, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	e, ok := idx.files[path]
	return e, ok
}

func (idx *Index) Set(e Entry) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.files[e.Path] = e
}

func (idx *Index) SetIfWins(remote Entry) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if local, ok := idx.files[remote.Path]; ok && !Wins(local, remote) {
		return false
	}
	idx.files[remote.Path] = remote
	return true
}

func (idx *Index) MarkDeleted(path string, at time.Time) Entry {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	e := idx.files[path]
	e.Path = path
	e.Deleted = true
	e.DeletedAt = at
	e.UpdatedAt = at
	e.Size = 0
	e.Hash = ""
	idx.files[path] = e
	return e
}

func (idx *Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.files)
}

func (idx *Index) GCTombstones(now time.Time, ttl time.Duration) int {
	if ttl <= 0 {
		return 0
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	cutoff := now.Add(-ttl)
	n := 0
	for path, e := range idx.files {
		t := e.DeletedAt
		if t.IsZero() {
			t = e.UpdatedAt
		}
		if e.Deleted && !t.IsZero() && t.Before(cutoff) {
			delete(idx.files, path)
			n++
		}
	}
	return n
}

func (idx *Index) Manifest() []Entry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return slices.Collect(maps.Values(idx.files))
}

func Wins(local, remote Entry) bool {
	if c := remote.UpdatedAt.Compare(local.UpdatedAt); c != 0 {
		return c > 0
	}
	return cmp.Or(
		boolCompare(remote.Deleted, local.Deleted),
		cmp.Compare(remote.Hash, local.Hash),
		cmp.Compare(remote.Mode, local.Mode),
		remote.ModTime.Compare(local.ModTime),
	) > 0
}

func boolCompare(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	default:
		return -1
	}
}
