package daemon

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"deedles.dev/tailsync/internal/index"
)

func TestNotifyTrackerClaimPreventsDoubleFanout(t *testing.T) {
	tr := newNotifyTracker()
	now := time.Now()
	h := index.Entry{Path: "a", Hash: "h1", UpdatedAt: now}
	c := tr.claim([]index.Entry{h})
	if len(c.hints) != 1 {
		t.Fatalf("first claim: %d", len(c.hints))
	}
	if got := tr.claim([]index.Entry{h}); len(got.hints) != 0 {
		t.Fatalf("second claim while in-flight should be empty: %d", len(got.hints))
	}
	c.release()
	c = tr.claim([]index.Entry{h})
	if len(c.hints) != 1 {
		t.Fatalf("after release claim again: %d", len(c.hints))
	}
	c.confirm()
	if got := tr.claim([]index.Entry{h}); len(got.hints) != 0 {
		t.Fatalf("after confirm claim should be empty: %d", len(got.hints))
	}
	newer := index.Entry{Path: "a", Hash: "h2", UpdatedAt: now}
	if got := tr.claim([]index.Entry{newer}); len(got.hints) != 1 {
		t.Fatalf("new version should be claimable: %d", len(got.hints))
	}
}

func TestNotifyTrackerMetaOnlyChangeIsClaimable(t *testing.T) {
	now := time.Now()
	base := index.Entry{Path: "a", Hash: "h", Mode: 0o644, ModTime: now, UpdatedAt: now}
	modeOnly := base
	modeOnly.Mode = 0o600
	mtimeOnly := base
	mtimeOnly.ModTime = now.Add(time.Second)

	for name, changed := range map[string]index.Entry{"mode": modeOnly, "mtime": mtimeOnly} {
		t.Run(name, func(t *testing.T) {
			tr := newNotifyTracker()
			tr.claim([]index.Entry{base}).confirm()
			if got := tr.claim([]index.Entry{base}); len(got.hints) != 0 {
				t.Fatalf("seen entry claimable again: %d", len(got.hints))
			}
			if got := tr.claim([]index.Entry{changed}); len(got.hints) != 1 {
				t.Fatalf("meta-only change with same UpdatedAt not claimable: %d", len(got.hints))
			}
		})
	}
}

func TestAlreadyHaveAll(t *testing.T) {
	d := testDaemon(t)
	now := time.Now()
	older := now.Add(-time.Hour)
	d.idx.Set(index.Entry{Path: "a", Hash: "x", UpdatedAt: older, Mode: 0o644, ModTime: older})

	if !d.alreadyHaveAll([]index.Entry{{Path: "a", Hash: "x", UpdatedAt: older, Mode: 0o644, ModTime: older}}) {
		t.Fatal("expected already have identical entry")
	}
	if d.alreadyHaveAll([]index.Entry{{Path: "a", Hash: "x", UpdatedAt: now, Mode: 0o644, ModTime: now}}) {
		t.Fatal("meta/LWW win should need pull")
	}
	if d.alreadyHaveAll([]index.Entry{{Path: "a", Hash: "y", UpdatedAt: now}}) {
		t.Fatal("hash mismatch should need pull")
	}
	if d.alreadyHaveAll([]index.Entry{{Path: "b", Hash: "x", UpdatedAt: now}}) {
		t.Fatal("missing path should need pull")
	}
}

func TestScheduleNotifyNoCandidatesDoesNotMark(t *testing.T) {
	d := testDaemon(t)
	d.nodeID = "local"
	d.cfg.NetMode = NetModePlain
	d.cfg.Peers = nil
	now := time.Now()
	hints := []index.Entry{{Path: "a", Hash: "h", UpdatedAt: now}}
	if d.scheduleNotify(t.Context(), hints) {
		t.Fatal("expected no fan-out with no mesh")
	}
	if got := d.notifySeen.claim(hints); len(got.hints) != 1 {
		t.Fatalf("keys should not be marked without successful notify, claimable=%d", len(got.hints))
	}
}

func TestRequestPullSafeAfterNilDaemon(t *testing.T) {
	var d *Daemon
	d.requestPull()
	d = testDaemon(t)
	d.requestPull()
}

func TestLateRequestPullAndOnNotifyAfterRun(t *testing.T) {
	dir := t.TempDir()
	state := t.TempDir()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := pc.LocalAddr().(*net.UDPAddr).Port
	_ = pc.Close()

	ready := make(chan struct{})
	d, err := New(Config{
		Dir:          dir,
		StateDir:     state,
		Hostname:     "late-cb",
		Port:         port,
		NetMode:      NetModePlain,
		ListenHost:   "127.0.0.1",
		ScanInterval: time.Hour,
		SyncInterval: time.Hour,
		DisableWatch: true,
		OnReady:      func() { close(ready) },
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(ctx) }()

	select {
	case <-ready:
	case err := <-errCh:
		t.Fatalf("Run: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("ready timeout")
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run after cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not exit")
	}

	d.requestPull()
	d.onNotify("peer-x", []index.Entry{
		{Path: "late.txt", Hash: "abc", UpdatedAt: time.Now()},
	})
	if d.needPull == nil {
		t.Fatal("needPull was niled after Run")
	}
	_ = os.RemoveAll(dir)
}

func TestDiscoveryCandidatesPins(t *testing.T) {
	d := testDaemon(t)
	d.cfg.Peers = []string{"127.0.0.1:1", "127.0.0.1:2"}
	cands := d.discoveryCandidates(context.Background())
	if len(cands) != 2 {
		t.Fatalf("pins: %v", cands)
	}
}
