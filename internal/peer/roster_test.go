package peer

import (
	"testing"
)

func TestRosterInstallAccept(t *testing.T) {
	r := NewRoster()
	s := &Session{nodeID: "b", localID: "a", dialer: true, addr: "127.0.0.1:1"}
	s.healthy.Store(true)
	ok, old := r.Install(s)
	if !ok || old != nil {
		t.Fatalf("ok=%v old=%v", ok, old)
	}
	if r.Get("b") != s {
		t.Fatal("expected session")
	}
}

func TestRosterRejectHealthyRedundant(t *testing.T) {
	r := NewRoster()
	// a < b so preferred dialer is a. Existing is dialer (a dialed b).
	cur := &Session{nodeID: "b", localID: "a", dialer: true, addr: "1"}
	cur.healthy.Store(true)
	r.Install(cur)

	// New inbound (b dialed a) — preferred dialer is a, so keep existing.
	neu := &Session{nodeID: "b", localID: "a", dialer: false, addr: "2"}
	neu.healthy.Store(true)
	ok, old := r.Install(neu)
	if ok || old != nil {
		t.Fatalf("ok=%v old=%v", ok, old)
	}
	if r.Get("b") != cur {
		t.Fatal("should keep existing")
	}
}

func TestRosterReplaceUnhealthy(t *testing.T) {
	r := NewRoster()
	cur := &Session{nodeID: "b", localID: "a", dialer: true, addr: "1"}
	cur.healthy.Store(false)
	r.Install(cur)

	neu := &Session{nodeID: "b", localID: "a", dialer: true, addr: "2"}
	neu.healthy.Store(true)
	ok, old := r.Install(neu)
	if !ok || old != cur {
		t.Fatalf("ok=%v old=%v", ok, old)
	}
	if r.Get("b") != neu {
		t.Fatal("should have new")
	}
}

func TestRosterRacePrefersSmallerDialer(t *testing.T) {
	r := NewRoster()
	// local=a, remote=b, a < b → preferred dialer a.
	// Existing is inbound (b dialed) — not preferred.
	cur := &Session{nodeID: "b", localID: "a", dialer: false, addr: "1"}
	cur.healthy.Store(true)
	r.Install(cur)

	// New outbound (a dialed) — preferred.
	neu := &Session{nodeID: "b", localID: "a", dialer: true, addr: "2"}
	neu.healthy.Store(true)
	ok, old := r.Install(neu)
	if !ok || old != cur {
		t.Fatalf("ok=%v old=%p want replaced", ok, old)
	}
	if r.Get("b") != neu {
		t.Fatal("preferred dialer should win")
	}
}

func TestRosterHealthy(t *testing.T) {
	r := NewRoster()
	s := &Session{nodeID: "p", localID: "me", addr: "x:1"}
	s.healthy.Store(true)
	r.Install(s)
	sick := &Session{nodeID: "q", localID: "me", addr: "y:1"}
	r.Install(sick)
	if got := r.Healthy(); len(got) != 1 || got[0] != s {
		t.Fatalf("%+v", got)
	}
	if !r.HasAddr("x:1") || r.HasAddr("y:1") {
		t.Fatal("HasAddr must report healthy sessions only")
	}
}

func TestPreferNewSession(t *testing.T) {
	// a < b: preferred dialer is a
	outbound := &Session{nodeID: "b", localID: "a", dialer: true}
	inbound := &Session{nodeID: "b", localID: "a", dialer: false}
	if !preferNewSession(outbound, inbound) {
		t.Fatal("outbound from smaller id should prefer new")
	}
	if preferNewSession(inbound, outbound) {
		t.Fatal("inbound should not replace preferred outbound")
	}
}
