package peer

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Default discovery tuning.
const (
	DefaultDiscoveryConcurrency = 32
	DefaultDiscoveryInterval    = 10 * time.Second
	DefaultDialTimeout          = 30 * time.Second
	discoveryBackoffBase        = 2 * time.Second
	discoveryBackoffMax         = 5 * time.Minute
	// After this many consecutive failures, park at max backoff (never ban).
	discoveryBackoffParkAfter = 5
)

// Candidate is a dial target from status, pins, or config.
type Candidate struct {
	// Addr is host:port.
	Addr string
}

// Discovery continuously dials candidates that are not yet connected.
// The in-flight semaphore is released before backoff accounting so other
// peers can dial while a failed address waits. Kick is non-blocking.
type Discovery struct {
	roster     *Roster
	log        *slog.Logger
	interval   time.Duration
	timeout    time.Duration // dial + handshake
	candidates func(ctx context.Context) []Candidate
	dialPeer   func(ctx context.Context, c Candidate) error

	// sem is a lifetime in-flight dial semaphore (not recreated per tick).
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

// newDiscovery expects cfg to already hold defaults (see NewManager).
func newDiscovery(roster *Roster, cfg Config, dialPeer func(ctx context.Context, c Candidate) error) *Discovery {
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

// Run dials candidates until ctx is cancelled. Ticks run one at a time.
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

// Kick requests an immediate discovery pass without blocking the caller.
// Coalesces with an already-queued pass.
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
	for _, c := range d.candidates(ctx) {
		if c.Addr == "" || d.roster.HasAddr(c.Addr) || !d.tryBeginDial(c.Addr) {
			continue
		}
		wg.Go(func() {
			defer d.endDial(c.Addr)
			select {
			case d.sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			dctx, cancel := context.WithTimeout(ctx, d.timeout)
			err := d.dialPeer(dctx, c)
			cancel()
			<-d.sem
			if err != nil {
				d.log.Debug("discovery dial", "addr", c.Addr, "err", err)
				d.softFail(c.Addr)
				return
			}
			d.clearBackoff(c.Addr)
		})
	}
	wg.Wait()
}

// tryBeginDial claims addr for dialing if it is not already in-flight and not
// in backoff. Returns false when the dial should be skipped.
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
