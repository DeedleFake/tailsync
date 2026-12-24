// Package index tracks the local view of the sync tree: a persistent file
// index for offline deletion detection and last-writer-wins conflict
// resolution, plus the scan that reconciles it with disk.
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

// Version is the on-disk schema version.
const Version = 1

// Entry describes a known file (or a deletion tombstone). It is also the
// manifest entry exchanged with peers, so its JSON shape is wire format.
type Entry struct {
	// Path is relative to the sync root, using forward slashes.
	Path    string      `json:"path"`
	Size    int64       `json:"size"`
	ModTime time.Time   `json:"mod_time"`
	Mode    os.FileMode `json:"mode"`
	// Hash is the hex SHA-256 of the contents (empty for tombstones).
	Hash      string    `json:"hash,omitempty"`
	Deleted   bool      `json:"deleted,omitempty"`
	DeletedAt time.Time `json:"deleted_at"`
	// UpdatedAt orders versions among peers (see Wins). Peers should keep
	// wall clocks roughly in sync.
	UpdatedAt time.Time `json:"updated_at"`
}

// Index is a thread-safe map of relative path → Entry, backed by a JSON file.
// Callers that need a multi-step view consistent with disk must serialize
// at a higher layer; the internal lock only guards single operations.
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

// New returns an empty in-memory index.
func New() *Index {
	return &Index{version: Version, files: make(map[string]Entry)}
}

// Load reads an index from path. A missing file yields an empty index bound to path.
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

// Save writes the index atomically. Disk I/O runs without holding the lock.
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

// Get returns the entry for path, if any.
func (idx *Index) Get(path string) (Entry, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	e, ok := idx.files[path]
	return e, ok
}

// Set stores or replaces an entry.
func (idx *Index) Set(e Entry) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.files[e.Path] = e
}

// SetIfWins stores remote only if it wins LWW against the current entry
// (or the path is unknown). Returns whether the index was updated.
func (idx *Index) SetIfWins(remote Entry) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if local, ok := idx.files[remote.Path]; ok && !Wins(local, remote) {
		return false
	}
	idx.files[remote.Path] = remote
	return true
}

// MarkDeleted records a tombstone for path.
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

// Len returns the number of entries including tombstones.
func (idx *Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.files)
}

// GCTombstones removes tombstones older than ttl (by DeletedAt, else
// UpdatedAt) and returns how many it removed. A peer that stays offline
// longer than ttl can reintroduce a dropped path as a plain add.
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

// Manifest returns all entries for peer exchange.
func (idx *Index) Manifest() []Entry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return slices.Collect(maps.Values(idx.files))
}

// Wins reports whether remote should replace local under last-writer-wins.
// Higher UpdatedAt wins. On a tie, entries that differ are ordered by a
// stable total order (Deleted, then Hash, Mode, ModTime) so both sides of a
// mutual sync converge on the same winner.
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
