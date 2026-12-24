package daemon

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"

	"deedles.dev/tailsync/internal/index"
)

func watchIgnore(root, name string) bool {
	if name == "" {
		return true
	}
	rel, err := filepath.Rel(root, name)
	if err != nil {
		return true
	}
	if rel == "." {
		return false
	}
	if !filepath.IsLocal(rel) {
		return true
	}
	for part := range strings.SplitSeq(filepath.ToSlash(rel), "/") {
		if index.IsReserved(part) {
			return true
		}
	}
	return false
}

func addWatchTree(w *fsnotify.Watcher, root, dir string) (added int, err error) {
	walkErr := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !d.IsDir() {
			return nil
		}
		if watchIgnore(root, path) {
			return fs.SkipDir
		}
		if addErr := w.Add(path); addErr != nil {
			if path == dir {
				return fmt.Errorf("watch %s: %w", path, addErr)
			}
			return nil
		}
		added++
		return nil
	})
	if walkErr != nil {
		return added, walkErr
	}
	if added == 0 {
		return 0, fmt.Errorf("no directories watched under %s", dir)
	}
	return added, nil
}

func (d *Daemon) startFSWatch(ctx context.Context, requestReconcile func()) (stop func()) {
	noop := func() {}
	if d.cfg.DisableWatch {
		d.log.Debug("fs watch disabled")
		return noop
	}

	w, err := fsnotify.NewWatcher()
	if err != nil {
		d.log.Warn("fs watch unavailable; using scan interval only", "err", err)
		return noop
	}
	added, err := addWatchTree(w, d.cfg.Dir, d.cfg.Dir)
	if err != nil || added == 0 {
		_ = w.Close()
		d.log.Warn("fs watch setup failed; using scan interval only", "err", err, "added", added)
		return noop
	}

	watchCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.watchLoop(watchCtx, w, requestReconcile)
	}()

	d.log.Info("fs watch started", "dir", d.cfg.Dir, "debounce", d.cfg.WatchDebounce, "dirs", added)
	return func() {
		cancel()
		<-done
	}
}

func (d *Daemon) watchLoop(ctx context.Context, w *fsnotify.Watcher, requestReconcile func()) {
	defer func() { _ = w.Close() }()

	// Timers since Go 1.23 never deliver a stale value after Stop or Reset.
	debounce := time.NewTimer(time.Hour)
	debounce.Stop()
	defer debounce.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-w.Events:
			if !ok {
				return
			}
			if watchIgnore(d.cfg.Dir, ev.Name) {
				continue
			}
			if ev.Has(fsnotify.Create) {
				if fi, err := os.Stat(ev.Name); err == nil && fi.IsDir() {
					_, _ = addWatchTree(w, d.cfg.Dir, ev.Name)
				}
			}
			if ev.Has(fsnotify.Remove) || ev.Has(fsnotify.Rename) {
				_ = w.Remove(ev.Name)
			}
			debounce.Reset(d.cfg.WatchDebounce)
		case err, ok := <-w.Errors:
			if !ok {
				return
			}
			if err != nil {
				d.log.Debug("fs watch error", "err", err)
			}
		case <-debounce.C:
			requestReconcile()
		}
	}
}
