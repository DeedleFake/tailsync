package daemon

import (
	"context"
	"fmt"
	"time"

	"deedles.dev/tailsync/internal/index"
)

func (d *Daemon) reconcile(ctx context.Context) (changed bool, hints []index.Entry, err error) {
	tx := d.lockSync()
	defer tx.unlock()

	changes, err := d.idx.Scan(ctx, d.root, time.Now())
	if err != nil {
		return false, nil, err
	}
	for _, c := range changes {
		d.log.Info("local change", "kind", string(c.Kind), "path", c.Entry.Path)
	}
	hints = d.idx.Apply(changes)
	n := len(hints)

	gc := 0
	if removed := d.idx.GCTombstones(time.Now(), d.cfg.TombstoneTTL); removed > 0 {
		d.log.Info("gc tombstones", "removed", removed)
		gc = removed
	}

	if n > 0 || gc > 0 || tx.hasUnsavedApplies() {
		if err := tx.save(); err != nil {
			return false, nil, fmt.Errorf("save index: %w", err)
		}
	}
	return n > 0, hints, nil
}
