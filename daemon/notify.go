package daemon

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"deedles.dev/tailsync/internal/index"
	"deedles.dev/tailsync/internal/peer"
	"deedles.dev/tailsync/internal/proto"
)

type contentKey struct {
	path      string
	hash      string
	deleted   bool
	mode      os.FileMode
	modTime   int64
	updatedAt int64
}

func contentKeyFrom(e index.Entry) contentKey {
	return contentKey{
		path:      e.Path,
		hash:      e.Hash,
		deleted:   e.Deleted,
		mode:      e.Mode,
		modTime:   e.ModTime.UnixNano(),
		updatedAt: e.UpdatedAt.UnixNano(),
	}
}

type notifyTracker struct {
	mu       sync.Mutex
	seen     map[contentKey]time.Time
	inflight map[contentKey]struct{}
}

func newNotifyTracker() *notifyTracker {
	return &notifyTracker{
		seen:     make(map[contentKey]time.Time),
		inflight: make(map[contentKey]struct{}),
	}
}

const notifySeenTTL = 10 * time.Minute

func (t *notifyTracker) lock() time.Time {
	t.mu.Lock()
	now := time.Now()
	for k, at := range t.seen {
		if now.Sub(at) > notifySeenTTL {
			delete(t.seen, k)
		}
	}
	return now
}

type notifyClaim struct {
	t     *notifyTracker
	hints []index.Entry
}

func (t *notifyTracker) claim(hints []index.Entry) notifyClaim {
	t.lock()
	defer t.mu.Unlock()
	var out []index.Entry
	for _, h := range hints {
		k := contentKeyFrom(h)
		_, seen := t.seen[k]
		_, inflight := t.inflight[k]
		if seen || inflight {
			continue
		}
		t.inflight[k] = struct{}{}
		out = append(out, h)
	}
	return notifyClaim{t: t, hints: out}
}

func (t *notifyTracker) mark(hints []index.Entry) {
	if len(hints) == 0 {
		return
	}
	now := t.lock()
	defer t.mu.Unlock()
	for _, h := range hints {
		k := contentKeyFrom(h)
		t.seen[k] = now
		delete(t.inflight, k)
	}
}

func (c notifyClaim) confirm() {
	c.t.mark(c.hints)
}

func (c notifyClaim) release() {
	if len(c.hints) == 0 {
		return
	}
	c.t.lock()
	defer c.t.mu.Unlock()
	for _, h := range c.hints {
		delete(c.t.inflight, contentKeyFrom(h))
	}
}

func (d *Daemon) scheduleNotify(ctx context.Context, hints []index.Entry) bool {
	if ctx.Err() != nil || d.mesh == nil {
		return false
	}
	sessions := d.mesh.Sessions()
	if len(sessions) == 0 {
		return false
	}

	var claim notifyClaim
	if len(hints) > 0 {
		claim = d.notifySeen.claim(hints)
		if len(claim.hints) == 0 {
			return false
		}
	}
	toSend := claim.hints

	d.log.Debug("notify fan-out", "peers", len(sessions), "hints", len(toSend))

	sem := make(chan struct{}, maxParallelNotifies)
	var (
		batchWG sync.WaitGroup
		anyOK   atomic.Bool
	)
	for _, sess := range sessions {
		batchWG.Add(1)
		d.notifyWG.Go(func() {
			defer batchWG.Done()
			if err := ctx.Err(); err != nil {
				return
			}
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			if err := d.notifySession(ctx, sess, toSend); err != nil {
				d.log.Debug("notify peer", "peer", sess.NodeID(), "err", err)
				return
			}
			anyOK.Store(true)
			if len(toSend) > 0 {
				claim.confirm()
			}
		})
	}
	if len(toSend) > 0 {
		d.notifyWG.Go(func() {
			batchWG.Wait()
			if !anyOK.Load() {
				claim.release()
			}
		})
	}
	return true
}

func (d *Daemon) notifySession(ctx context.Context, sess *peer.Session, hints []index.Entry) error {
	nctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := sess.OpenStream(nctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(15 * time.Second))

	if err := proto.Encode(conn, proto.NewNotify(d.nodeID, d.cfg.Port, hints)); err != nil {
		d.invalidateSessionOnHardIO(sess, err)
		return err
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	ack, err := proto.Decode(conn)
	if err == nil && ack.Header.Type == proto.TypeNotifyOK {
		d.log.Debug("notify ack", "peer", sess.NodeID())
	}
	return nil
}

func (d *Daemon) onNotify(remoteNode string, hints []index.Entry) {
	if len(hints) > 0 && d.alreadyHaveAll(hints) {
		d.log.Debug("notify ignored; already have content", "remote_node", remoteNode, "hints", len(hints))
		d.notifySeen.mark(hints)
		return
	}

	d.requestPull()
}

func (d *Daemon) alreadyHaveAll(hints []index.Entry) bool {
	for _, h := range hints {
		local, ok := d.idx.Get(h.Path)
		if !ok {
			return false
		}
		if index.Wins(local, h) {
			return false
		}
	}
	return true
}

func (d *Daemon) requestPull() {
	if d == nil || d.needPull == nil {
		return
	}
	d.needPull.request()
}
