package peer

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const (
	DefaultDiscoveryConcurrency = 32
	DefaultDiscoveryInterval    = 10 * time.Second
	DefaultDialTimeout          = 30 * time.Second
	discoveryBackoffBase        = 2 * time.Second
	discoveryBackoffMax         = 5 * time.Minute
	discoveryBackoffParkAfter   = 5
)

type Discovery struct {
	roster     *Roster
	log        *slog.Logger
	interval   time.Duration
	timeout    time.Duration
	candidates func(ctx context.Context) []string
	dialPeer   func(ctx context.Context, addr string) error

	sem  chan struct{}
	kick chan struct{}

	mu       sync.Mutex
	backoff  map[string]addrBackoff
	inflight map[string]struct{}
}

type addrBackoff struct {
	until  time.Time
	streak int
}

func newDiscovery(roster *Roster, cfg Config, dialPeer func(ctx context.Context, addr string) error) *Discovery {
	cfg = cfg.withDefaults()
	return &Discovery{
		roster:     roster,
		log:        cfg.Logger,
		interval:   cfg.DiscoveryInterval,
		timeout:    cfg.DialTimeout + cfg.HandshakeTimeout,
		candidates: cfg.Candidates,
		dialPeer:   dialPeer,
		sem:        make(chan struct{}, cfg.DiscoveryConcurrency),
		kick:       make(chan struct{}, 1),
		backoff:    make(map[string]addrBackoff),
		inflight:   make(map[string]struct{}),
	}
}

func (d *Discovery) Run(ctx context.Context) {
	if d.candidates == nil {
		return
	}
	d.tick(ctx)
	t := time.NewTicker(d.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-d.kick:
		}
		d.tick(ctx)
	}
}

func (d *Discovery) Kick() {
	select {
	case d.kick <- struct{}{}:
	default:
	}
}

func (d *Discovery) tick(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	var wg sync.WaitGroup
	for _, addr := range d.candidates(ctx) {
		if addr == "" || d.roster.HasAddr(addr) || !d.tryBeginDial(addr) {
			continue
		}
		wg.Go(func() {
			defer d.endDial(addr)
			select {
			case d.sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			dctx, cancel := context.WithTimeout(ctx, d.timeout)
			err := d.dialPeer(dctx, addr)
			cancel()
			<-d.sem
			if err != nil {
				d.log.Debug("discovery dial", "addr", addr, "err", err)
				d.softFail(addr)
				return
			}
			d.clearBackoff(addr)
		})
	}
	wg.Wait()
}

func (d *Discovery) tryBeginDial(addr string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.inflight[addr]; ok {
		return false
	}
	if time.Now().Before(d.backoff[addr].until) {
		return false
	}
	d.inflight[addr] = struct{}{}
	return true
}

func (d *Discovery) endDial(addr string) {
	d.mu.Lock()
	delete(d.inflight, addr)
	d.mu.Unlock()
}

func (d *Discovery) softFail(addr string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ab := d.backoff[addr]
	ab.streak++
	ab.until = time.Now().Add(discoveryBackoffDuration(ab.streak))
	d.backoff[addr] = ab
}

func (d *Discovery) clearBackoff(addr string) {
	d.mu.Lock()
	delete(d.backoff, addr)
	d.mu.Unlock()
}

func discoveryBackoffDuration(streak int) time.Duration {
	n := min(max(streak, 1), discoveryBackoffParkAfter)
	return min(discoveryBackoffBase<<(n-1), discoveryBackoffMax)
}
