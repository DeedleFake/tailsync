package daemon

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"deedles.dev/tailsync/internal/index"
)

type signal chan struct{}

func newSignal() signal {
	return make(chan struct{}, 1)
}

func (s signal) request() {
	select {
	case s <- struct{}{}:
	default:
	}
}

// Run starts the daemon until ctx is cancelled.
func (d *Daemon) Run(ctx context.Context) error {
	if err := os.MkdirAll(d.cfg.StateDir, 0o755); err != nil {
		return fmt.Errorf("create state dir: %w", err)
	}
	if err := os.MkdirAll(d.cfg.Dir, 0o755); err != nil {
		return fmt.Errorf("create sync dir: %w", err)
	}

	root, err := os.OpenRoot(d.cfg.Dir)
	if err != nil {
		return fmt.Errorf("open sync root: %w", err)
	}
	d.root = root
	stopWatch := func() {}
	defer func() {
		stopWatch()
		d.closeMesh()
		d.streamWG.Wait()
		d.pullWG.Wait()
		d.notifyWG.Wait()
		d.closeNetworkBackend()
		_ = root.Close()
		d.root = nil
	}()

	indexPath := filepath.Join(d.cfg.StateDir, "index.json")
	idx, err := index.Load(indexPath)
	if err != nil {
		return fmt.Errorf("load index: %w", err)
	}
	d.idx = idx
	d.nodeID = d.cfg.Hostname

	hooks := d.cfg.hooks
	changed, hints, err := d.reconcile(ctx)
	if err != nil {
		return fmt.Errorf("initial reconcile: %w", err)
	}
	if hooks.AfterReconcile != nil {
		hooks.AfterReconcile(changed)
	}

	if err := d.listen(ctx); err != nil {
		return err
	}

	needReconcile := newSignal()

	stopWatch = d.startFSWatch(ctx, needReconcile.request)

	d.log.Info("tailsync started",
		"dir", d.cfg.Dir,
		"state", d.cfg.StateDir,
		"hostname", d.nodeID,
		"port", d.cfg.Port,
		"net_mode", d.cfg.NetMode.String(),
		"index_entries", d.idx.Len(),
		"max_file_bytes", d.cfg.MaxFileBytes,
		"watch", !d.cfg.DisableWatch,
		"discovery_concurrency", d.cfg.DiscoveryConcurrency,
		"pull_stream_concurrency", d.cfg.PullStreamConcurrency,
	)
	if d.cfg.OnReady != nil {
		d.cfg.OnReady()
	}

	scanTick := time.NewTicker(d.cfg.ScanInterval)
	defer scanTick.Stop()
	syncTick := time.NewTicker(d.cfg.SyncInterval)
	defer syncTick.Stop()

	d.pullWG.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-d.needPull:
			}
			d.pullPeers(ctx)
			if hooks.AfterSyncPeers != nil {
				hooks.AfterSyncPeers()
			}
		}
	})

	if d.mesh != nil {
		d.mesh.KickDiscovery()
	}
	if changed {
		if d.scheduleNotify(ctx, hints) && hooks.AfterNotify != nil {
			hooks.AfterNotify()
		}
	}
	d.requestPull()

	doReconcile := func() {
		changed, hints, err := d.reconcile(ctx)
		if err != nil {
			d.log.Error("reconcile", "err", err)
			return
		}
		if hooks.AfterReconcile != nil {
			hooks.AfterReconcile(changed)
		}
		if changed {
			if d.scheduleNotify(ctx, hints) && hooks.AfterNotify != nil {
				hooks.AfterNotify()
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			d.log.Info("shutting down")
			tx := d.lockSync()
			if err := tx.save(); err != nil {
				d.log.Error("save index on shutdown", "err", err)
			}
			tx.unlock()
			return nil
		case <-scanTick.C:
			doReconcile()
		case <-needReconcile:
			doReconcile()
		case <-syncTick.C:
			d.requestPull()
		}
	}
}
