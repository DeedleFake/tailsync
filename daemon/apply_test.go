package daemon

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"deedles.dev/tailsync/internal/index"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func testDaemon(t *testing.T) *Daemon {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return &Daemon{
		cfg: Config{
			Dir:          dir,
			MaxFileBytes: DefaultMaxFileBytes,
			BlockSize:    4096,
		},
		log:        slog.Default(),
		idx:        index.New(),
		root:       root,
		notifySeen: newNotifyTracker(),
		needPull:   newSignal(),
		pullSem:    make(chan struct{}, DefaultPullStreamConcurrency),
		serveSem:   make(chan struct{}, DefaultPullStreamConcurrency),
	}
}

func simulateUnlockedContentApply(d *Daemon, re index.Entry, data []byte, delay time.Duration) (bool, error) {
	tx := d.lockSync()
	if cur, ok := d.idx.Get(re.Path); ok && !index.Wins(cur, re) {
		tx.unlock()
		return false, nil
	}
	tx.unlock()

	if delay > 0 {
		time.Sleep(delay)
	}

	got := sha256Hex(data)
	if got != re.Hash {
		return false, peerLogical("hash mismatch in test harness")
	}

	tx = d.lockSync()
	defer tx.unlock()
	return tx.commitContent(re, data, got)
}

func TestDecideApply(t *testing.T) {
	now := time.Now()
	older := now.Add(-time.Hour)
	newer := now.Add(time.Hour)

	t.Run("tombstone absent", func(t *testing.T) {
		re := remoteEntry{index.Entry{Path: "a", Deleted: true, UpdatedAt: now}}
		d := decideApply(index.Entry{}, false, re, false)
		if d.kind != applyTombstone {
			t.Fatalf("kind %v want tombstone", d.kind)
		}
	})

	t.Run("tombstone on local tombstone", func(t *testing.T) {
		local := index.Entry{Path: "a", Deleted: true, UpdatedAt: older}
		re := remoteEntry{index.Entry{Path: "a", Deleted: true, UpdatedAt: newer}}
		d := decideApply(local, true, re, false)
		if d.kind != applyTombstone {
			t.Fatalf("kind %v want tombstone", d.kind)
		}
	})

	t.Run("delete live when remote wins", func(t *testing.T) {
		local := index.Entry{Path: "a", Hash: "x", UpdatedAt: older}
		re := remoteEntry{index.Entry{Path: "a", Deleted: true, UpdatedAt: newer}}
		d := decideApply(local, true, re, true)
		if d.kind != applyDeleteLive {
			t.Fatalf("kind %v want deleteLive", d.kind)
		}
	})

	t.Run("noop delete when local wins", func(t *testing.T) {
		local := index.Entry{Path: "a", Hash: "x", UpdatedAt: newer}
		re := remoteEntry{index.Entry{Path: "a", Deleted: true, UpdatedAt: older}}
		d := decideApply(local, true, re, true)
		if d.kind != applyNoop {
			t.Fatalf("kind %v want noop", d.kind)
		}
	})

	t.Run("same hash meta only", func(t *testing.T) {
		local := index.Entry{Path: "a", Hash: "h", Mode: 0o644, UpdatedAt: older, ModTime: older}
		re := remoteEntry{index.Entry{Path: "a", Hash: "h", Mode: 0o600, UpdatedAt: newer, ModTime: newer}}
		d := decideApply(local, true, re, true)
		if d.kind != applyMetaOnly {
			t.Fatalf("kind %v want metaOnly", d.kind)
		}
	})

	t.Run("same hash missing disk pulls content", func(t *testing.T) {
		local := index.Entry{Path: "a", Hash: "h", Mode: 0o644, UpdatedAt: older}
		re := remoteEntry{index.Entry{Path: "a", Hash: "h", Mode: 0o600, UpdatedAt: newer}}
		d := decideApply(local, true, re, false)
		if d.kind != applyContent || d.useDelta {
			t.Fatalf("kind %v useDelta %v want content full", d.kind, d.useDelta)
		}
	})

	t.Run("content with delta", func(t *testing.T) {
		local := index.Entry{Path: "a", Hash: "old", UpdatedAt: older}
		re := remoteEntry{index.Entry{Path: "a", Hash: "new", UpdatedAt: newer}}
		d := decideApply(local, true, re, true)
		if d.kind != applyContent || !d.useDelta {
			t.Fatalf("kind %v useDelta %v want content delta", d.kind, d.useDelta)
		}
	})

	t.Run("content full when no local", func(t *testing.T) {
		re := remoteEntry{index.Entry{Path: "a", Hash: "new", UpdatedAt: newer}}
		d := decideApply(index.Entry{}, false, re, false)
		if d.kind != applyContent || d.useDelta {
			t.Fatalf("kind %v useDelta %v want content full", d.kind, d.useDelta)
		}
	})

	t.Run("noop when local wins content", func(t *testing.T) {
		local := index.Entry{Path: "a", Hash: "local", UpdatedAt: newer}
		re := remoteEntry{index.Entry{Path: "a", Hash: "remote", UpdatedAt: older}}
		d := decideApply(local, true, re, true)
		if d.kind != applyNoop {
			t.Fatalf("kind %v want noop", d.kind)
		}
	})
}

func TestParseRemote(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name    string
		in      index.Entry
		wantErr bool
	}{
		{"bad path", index.Entry{Path: "../escape", Hash: "h", UpdatedAt: now}, true},
		{"live empty hash", index.Entry{Path: "a", UpdatedAt: now}, true},
		{"tombstone empty hash", index.Entry{Path: "a", Deleted: true, UpdatedAt: now}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseRemote(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err %v wantErr %v", err, tt.wantErr)
			}
			if err == nil && got.Path != tt.in.Path {
				t.Fatalf("path %q want %q", got.Path, tt.in.Path)
			}
		})
	}
}

func TestCommitContentIndexMatchesDisk(t *testing.T) {
	d := testDaemon(t)
	path := "p"
	data := []byte("same-content")
	hash := sha256Hex(data)
	mt := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	updated := time.Now().UTC()

	full := filepath.Join(d.cfg.Dir, path)
	if err := os.WriteFile(full, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(full, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(full, mt, mt); err != nil {
		t.Fatal(err)
	}
	cur := index.Entry{Path: path, Hash: hash, Size: int64(len(data)), Mode: 0o644, ModTime: mt, UpdatedAt: updated}
	d.idx.Set(cur)

	re := cur
	re.Mode = os.ModeSetuid | 0o600
	if !index.Wins(cur, re) {
		t.Fatal("test setup: remote must win")
	}

	tx := d.lockSync()
	did, err := tx.commitContent(re, data, hash)
	tx.unlock()
	if err != nil {
		t.Fatal(err)
	}
	if !did {
		t.Fatal("commit should apply")
	}
	fi, err := d.root.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	e, _ := d.idx.Get(path)
	if e.Mode != fi.Mode().Perm() {
		t.Fatalf("index mode %v, disk mode %v", e.Mode, fi.Mode().Perm())
	}
}

func TestFileMode(t *testing.T) {
	if fileMode(0) != 0o644 {
		t.Fatalf("zero → 0o644")
	}
	if fileMode(0o755) != 0o755 {
		t.Fatalf("preserve non-zero")
	}
}

func TestConcurrentSamePathCommitLWW(t *testing.T) {
	d := testDaemon(t)
	path := "conflict.txt"
	older := time.Now().Add(-time.Hour).UTC()
	newer := time.Now().UTC()

	winnerData := []byte("winner-content")
	loserData := []byte("loser-content!!")
	winHash := sha256Hex(winnerData)
	loseHash := sha256Hex(loserData)

	winner := index.Entry{
		Path: path, Hash: winHash, Size: int64(len(winnerData)),
		UpdatedAt: newer, Mode: 0o644, ModTime: newer,
	}
	loser := index.Entry{
		Path: path, Hash: loseHash, Size: int64(len(loserData)),
		UpdatedAt: older, Mode: 0o644, ModTime: older,
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, _ = simulateUnlockedContentApply(d, loser, loserData, 40*time.Millisecond)
	}()
	go func() {
		defer wg.Done()
		<-start
		_, _ = simulateUnlockedContentApply(d, winner, winnerData, 0)
	}()
	close(start)
	wg.Wait()

	e, ok := d.idx.Get(path)
	if !ok || e.Deleted || e.Hash != winHash {
		t.Fatalf("index entry %+v want hash %s", e, winHash)
	}
	data, err := d.root.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != string(winnerData) {
		t.Fatalf("disk %q want %q", data, winnerData)
	}
}

func TestConcurrentContentVsTombstone(t *testing.T) {
	d := testDaemon(t)
	path := "gone.txt"
	older := time.Now().Add(-time.Hour).UTC()
	newer := time.Now().UTC()

	seedData := []byte("seed")
	seedHash := sha256Hex(seedData)
	tx := d.lockSync()
	if _, err := tx.commitContent(index.Entry{
		Path: path, Hash: seedHash, Size: int64(len(seedData)),
		UpdatedAt: older, Mode: 0o644, ModTime: older,
	}, seedData, seedHash); err != nil {
		tx.unlock()
		t.Fatal(err)
	}
	tx.unlock()

	tomb := index.Entry{
		Path: path, Deleted: true, UpdatedAt: newer, DeletedAt: newer,
	}
	lateData := []byte("should-not-land")
	lateHash := sha256Hex(lateData)
	late := index.Entry{
		Path: path, Hash: lateHash, Size: int64(len(lateData)),
		UpdatedAt: older.Add(time.Minute), Mode: 0o644,
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, _ = simulateUnlockedContentApply(d, late, lateData, 40*time.Millisecond)
	}()
	go func() {
		defer wg.Done()
		<-start
		tx := d.lockSync()
		defer tx.unlock()
		_, _ = tx.deleteLive(tomb)
	}()
	close(start)
	wg.Wait()

	e, ok := d.idx.Get(path)
	if !ok || !e.Deleted {
		t.Fatalf("want tombstone, got ok=%v entry=%+v", ok, e)
	}
	if _, err := d.root.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file should be gone, stat err=%v", err)
	}
}

func TestPostPullLWWDropLeavesDisk(t *testing.T) {
	d := testDaemon(t)
	path := "stable.txt"
	older := time.Now().Add(-time.Hour).UTC()
	newer := time.Now().UTC()

	winnerData := []byte("stable-winner")
	winHash := sha256Hex(winnerData)
	winner := index.Entry{
		Path: path, Hash: winHash, Size: int64(len(winnerData)),
		UpdatedAt: newer, Mode: 0o644, ModTime: newer,
	}
	tx := d.lockSync()
	if _, err := tx.commitContent(winner, winnerData, winHash); err != nil {
		tx.unlock()
		t.Fatal(err)
	}
	tx.unlock()

	loserData := []byte("overwrite-me?")
	loseHash := sha256Hex(loserData)
	loser := index.Entry{
		Path: path, Hash: loseHash, Size: int64(len(loserData)),
		UpdatedAt: older, Mode: 0o644, ModTime: older,
	}
	did, err := simulateUnlockedContentApply(d, loser, loserData, 0)
	if err != nil {
		t.Fatal(err)
	}
	if did {
		t.Fatal("loser should not commit")
	}
	data, err := os.ReadFile(filepath.Join(d.cfg.Dir, path))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != string(winnerData) {
		t.Fatalf("disk changed: %q", data)
	}
}

func TestCommitContentDoesNotClobberUnindexedFile(t *testing.T) {
	d := testDaemon(t)
	path := "new-local.txt"
	localData := []byte("user-created-this-file-before-scan")
	if err := os.WriteFile(filepath.Join(d.cfg.Dir, path), localData, 0o644); err != nil {
		t.Fatal(err)
	}

	remoteData := []byte("peer-bytes")
	now := time.Now().UTC()
	re := index.Entry{
		Path: path, Hash: sha256Hex(remoteData), Size: int64(len(remoteData)),
		UpdatedAt: now, Mode: 0o644, ModTime: now,
	}
	tx := d.lockSync()
	did, err := tx.commitContent(re, remoteData, re.Hash)
	tx.unlock()
	if err != nil {
		t.Fatal(err)
	}
	if did {
		t.Fatal("commit should skip unsynced local create")
	}
	got, err := os.ReadFile(filepath.Join(d.cfg.Dir, path))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(localData) {
		t.Fatalf("local file overwritten: %q", got)
	}
	if _, ok := d.idx.Get(path); ok {
		t.Fatal("index should not record skipped commit")
	}
}

func TestCommitContentDoesNotClobberUnsyncedEdit(t *testing.T) {
	d := testDaemon(t)
	path := "edited.txt"
	seed := []byte("seed")
	seedHash := sha256Hex(seed)
	older := time.Now().Add(-time.Hour).UTC()
	tx := d.lockSync()
	if _, err := tx.commitContent(index.Entry{
		Path: path, Hash: seedHash, Size: int64(len(seed)),
		UpdatedAt: older, Mode: 0o644, ModTime: older,
	}, seed, seedHash); err != nil {
		tx.unlock()
		t.Fatal(err)
	}
	tx.unlock()

	localData := []byte("much-longer-local-edit-so-size-drifts")
	if err := os.WriteFile(filepath.Join(d.cfg.Dir, path), localData, 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := d.root.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	e, _ := d.idx.Get(path)
	if fi.Size() == e.Size && fi.ModTime().Equal(e.ModTime) {
		t.Fatal("test setup: edit did not drift from index")
	}

	remoteData := []byte("peer-newer")
	newer := time.Now().UTC()
	re := index.Entry{
		Path: path, Hash: sha256Hex(remoteData), Size: int64(len(remoteData)),
		UpdatedAt: newer, Mode: 0o644, ModTime: newer,
	}
	tx = d.lockSync()
	did, err := tx.commitContent(re, remoteData, re.Hash)
	tx.unlock()
	if err != nil {
		t.Fatal(err)
	}
	if did {
		t.Fatal("commit should skip unsynced local edit")
	}
	got, err := os.ReadFile(filepath.Join(d.cfg.Dir, path))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(localData) {
		t.Fatalf("local edit overwritten: %q", got)
	}
	e2, _ := d.idx.Get(path)
	if e2.Hash != seedHash {
		t.Fatalf("index hash moved to %s", e2.Hash)
	}
}

func TestDeleteLiveDoesNotRemoveUnsyncedEdit(t *testing.T) {
	d := testDaemon(t)
	path := "keep-me.txt"
	seed := []byte("seed")
	seedHash := sha256Hex(seed)
	older := time.Now().Add(-time.Hour).UTC()
	tx := d.lockSync()
	if _, err := tx.commitContent(index.Entry{
		Path: path, Hash: seedHash, Size: int64(len(seed)),
		UpdatedAt: older, Mode: 0o644, ModTime: older,
	}, seed, seedHash); err != nil {
		tx.unlock()
		t.Fatal(err)
	}
	tx.unlock()

	localData := []byte("edited-after-index-snapshot")
	if err := os.WriteFile(filepath.Join(d.cfg.Dir, path), localData, 0o644); err != nil {
		t.Fatal(err)
	}

	newer := time.Now().UTC()
	tomb := index.Entry{Path: path, Deleted: true, UpdatedAt: newer, DeletedAt: newer}
	tx = d.lockSync()
	did, err := tx.deleteLive(tomb)
	tx.unlock()
	if err != nil {
		t.Fatal(err)
	}
	if did {
		t.Fatal("delete should skip unsynced local edit")
	}
	got, err := os.ReadFile(filepath.Join(d.cfg.Dir, path))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(localData) {
		t.Fatalf("file removed or changed: %q", got)
	}
	e, ok := d.idx.Get(path)
	if !ok || e.Deleted {
		t.Fatalf("index should stay live, got ok=%v %+v", ok, e)
	}
}

func TestDiskUnsynced(t *testing.T) {
	d := testDaemon(t)
	path := "x.txt"
	unsynced, err := d.diskUnsynced(path, index.Entry{}, false)
	if err != nil || unsynced {
		t.Fatalf("missing path: unsynced=%v err=%v", unsynced, err)
	}
	if err := os.WriteFile(filepath.Join(d.cfg.Dir, path), []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	unsynced, err = d.diskUnsynced(path, index.Entry{}, false)
	if err != nil || !unsynced {
		t.Fatalf("unindexed file: unsynced=%v err=%v", unsynced, err)
	}
	fi, err := d.root.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	cur := index.Entry{Path: path, Size: fi.Size(), ModTime: fi.ModTime()}
	unsynced, err = d.diskUnsynced(path, cur, true)
	if err != nil || unsynced {
		t.Fatalf("matching live: unsynced=%v err=%v", unsynced, err)
	}
	if err := os.WriteFile(filepath.Join(d.cfg.Dir, path), []byte("abcd"), 0o644); err != nil {
		t.Fatal(err)
	}
	unsynced, err = d.diskUnsynced(path, cur, true)
	if err != nil || !unsynced {
		t.Fatalf("size drift: unsynced=%v err=%v", unsynced, err)
	}
}
