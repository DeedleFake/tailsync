package daemon

import (
	"context"
	"sync"
	"time"

	"tailscale.com/client/local"
	"tailscale.com/ipn"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/tsnet"
)

type authURLTracker struct {
	mu      sync.Mutex
	lastURL string
	emit    func(url string)
}

func newAuthURLTracker(emit func(url string)) *authURLTracker {
	return &authURLTracker{emit: emit}
}

func (t *authURLTracker) observe(url string) {
	if url == "" {
		return
	}
	t.mu.Lock()
	if url == t.lastURL {
		t.mu.Unlock()
		return
	}
	t.lastURL = url
	t.mu.Unlock()
	t.emit(url)
}

func authURLFromNotify(n ipn.Notify) string {
	if n.BrowseToURL != nil {
		if u := *n.BrowseToURL; u != "" {
			return u
		}
	}
	if n.InitialStatus != nil {
		if u := n.InitialStatus.AuthURL; u != "" {
			return u
		}
	}
	return ""
}

func backendRunning(st *ipnstate.Status) bool {
	return st != nil && st.BackendState == "Running"
}

func notifyBackendRunning(n ipn.Notify) bool {
	if n.State != nil && *n.State == ipn.Running {
		return true
	}
	return n.InitialStatus != nil && backendRunning(n.InitialStatus)
}

func authURLToObserve(st *ipnstate.Status) string {
	if st == nil || backendRunning(st) {
		return ""
	}
	return st.AuthURL
}

func (d *Daemon) watchTSNetAuthURL(ctx context.Context, s *tsnet.Server, tracker *authURLTracker) {
	lc, err := waitLocalClient(ctx, s)
	if err != nil {
		return
	}

	busCtx, busCancel := context.WithCancel(ctx)
	busDone := make(chan struct{})
	go func() {
		defer close(busDone)
		d.watchIPNAuthBus(busCtx, lc, tracker)
	}()
	defer func() {
		busCancel()
		<-busDone
	}()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	wake := busDone
	for !d.pollAuthStatus(ctx, lc, tracker) {
		select {
		case <-ctx.Done():
			return
		case <-wake:
			wake = nil
		case <-ticker.C:
		}
	}
}

func waitLocalClient(ctx context.Context, s *tsnet.Server) (*local.Client, error) {
	if lc, err := s.LocalClient(); err == nil {
		return lc, nil
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if lc, err := s.LocalClient(); err == nil {
				return lc, nil
			}
		}
	}
}

func (d *Daemon) watchIPNAuthBus(ctx context.Context, lc *local.Client, tracker *authURLTracker) {
	watcher, err := lc.WatchIPNBus(ctx, ipn.NotifyInitialState|ipn.NotifyInitialStatus)
	if err != nil {
		d.log.Debug("tsnet auth bus watch unavailable", "err", err)
		return
	}
	defer watcher.Close()

	for {
		n, err := watcher.Next()
		if err != nil {
			return
		}
		if notifyBackendRunning(n) {
			return
		}
		if u := authURLFromNotify(n); u != "" {
			tracker.observe(u)
		}
		if n.State != nil && *n.State == ipn.NeedsLogin {
			if d.pollAuthStatus(ctx, lc, tracker) {
				return
			}
		}
	}
}

func (d *Daemon) pollAuthStatus(ctx context.Context, lc *local.Client, tracker *authURLTracker) bool {
	st, err := lc.StatusWithoutPeers(ctx)
	if err != nil {
		return false
	}
	if backendRunning(st) {
		return true
	}
	if u := authURLToObserve(st); u != "" {
		tracker.observe(u)
	}
	return false
}
