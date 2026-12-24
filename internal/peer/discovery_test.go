package peer

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

func testDiscovery(roster *Roster, concurrency int, cands []Candidate, dial func(ctx context.Context, c Candidate) error) *Discovery {
	return newDiscovery(roster, Config{
		Logger:               slog.Default(),
		DiscoveryConcurrency: concurrency,
		DiscoveryInterval:    time.Hour,
		DialTimeout:          time.Second,
		HandshakeTimeout:     time.Second,
		Candidates:           func(ctx context.Context) []Candidate { return cands },
	}, dial)
}

func (d *Discovery) inBackoff(addr string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return time.Now().Before(d.backoff[addr].until)
}

func TestDiscoveryBackoffDuration(t *testing.T) {
	if d := discoveryBackoffDuration(1); d != discoveryBackoffBase {
		t.Fatalf("streak1: %v", d)
	}
	if d := discoveryBackoffDuration(2); d != 2*discoveryBackoffBase {
		t.Fatalf("streak2: %v", d)
	}
	d5 := discoveryBackoffDuration(5)
	d10 := discoveryBackoffDuration(10)
	if d5 != d10 {
		t.Fatalf("park after %d: %v vs %v", discoveryBackoffParkAfter, d5, d10)
	}
	if d5 > discoveryBackoffMax {
		t.Fatalf("exceeded max: %v", d5)
	}
}

func TestDiscoverySemaphoreReleasedBeforeBackoff(t *testing.T) {
	// Ensure concurrent dials for different addrs proceed while one is in backoff.
	var dials atomic.Int32
	block := make(chan struct{})
	firstStarted := make(chan struct{})

	d := testDiscovery(NewRoster(), 1, []Candidate{{Addr: "a:1"}, {Addr: "b:2"}}, func(ctx context.Context, c Candidate) error {
		dials.Add(1)
		if c.Addr == "a:1" {
			close(firstStarted)
			<-block
		}
		return context.DeadlineExceeded
	})

	done := make(chan struct{})
	go func() {
		d.tick(t.Context())
		close(done)
	}()

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first dial did not start")
	}
	// With concurrency 1, second waits on semaphore until first releases.
	close(block)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("tick did not finish")
	}
	if n := dials.Load(); n != 2 {
		t.Fatalf("expected both dials, got %d", n)
	}
	if !d.inBackoff("a:1") || !d.inBackoff("b:2") {
		t.Fatal("expected backoff on both")
	}
}

func TestDiscoverySkipsConnected(t *testing.T) {
	roster := NewRoster()
	s := &Session{nodeID: "p", localID: "me", addr: "127.0.0.1:9"}
	s.healthy.Store(true)
	roster.Install(s)

	var dials atomic.Int32
	d := testDiscovery(roster, 4, []Candidate{{Addr: "127.0.0.1:9"}, {Addr: "127.0.0.1:10"}}, func(ctx context.Context, c Candidate) error {
		dials.Add(1)
		return nil
	})
	d.tick(context.Background())
	if dials.Load() != 1 {
		t.Fatalf("should dial only unconnected, got %d", dials.Load())
	}
}

func TestDiscoveryNeverPermanentBan(t *testing.T) {
	d := testDiscovery(NewRoster(), 1, nil, nil)
	for range 20 {
		d.softFail("x:1")
	}
	// Parked but still has finite until; force expiry.
	d.mu.Lock()
	ab := d.backoff["x:1"]
	ab.until = time.Now().Add(-time.Second)
	d.backoff["x:1"] = ab
	d.mu.Unlock()
	if d.inBackoff("x:1") {
		t.Fatal("expired backoff must allow re-dial")
	}
	if !d.tryBeginDial("x:1") {
		t.Fatal("expired backoff must allow tryBeginDial")
	}
	d.endDial("x:1")
}

func TestDiscoveryKickNonBlocking(t *testing.T) {
	d := testDiscovery(NewRoster(), 1, nil, nil)
	// Kick must not block even when Run is not consuming.
	done := make(chan struct{})
	go func() {
		d.Kick()
		d.Kick()
		d.Kick()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Kick blocked")
	}
}
