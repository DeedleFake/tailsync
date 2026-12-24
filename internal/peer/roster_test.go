package peer

import (
	"log/slog"
	"testing"
)

func testSession(nodeID, localID, addr string, dialer, healthy bool) *Session {
	s := newSession(nodeID, localID, addr, dialer, nil, slog.Default(), nil)
	s.healthy.Store(healthy)
	return s
}

func TestRosterInstallAccept(t *testing.T) {
	r := NewRoster()
	s := testSession("b", "a", "127.0.0.1:1", true, true)
	if !r.Install(s) {
		t.Fatal("install rejected")
	}
	if r.Get("b") != s {
		t.Fatal("expected session")
	}
}

func TestRosterRejectHealthyRedundant(t *testing.T) {
	r := NewRoster()
	cur := testSession("b", "a", "1", true, true)
	r.Install(cur)

	neu := testSession("b", "a", "2", false, true)
	if r.Install(neu) {
		t.Fatal("redundant session installed")
	}
	if r.Get("b") != cur || cur.Closed() {
		t.Fatal("should keep existing open")
	}
}

func TestRosterReplaceUnhealthy(t *testing.T) {
	r := NewRoster()
	cur := testSession("b", "a", "1", true, false)
	r.Install(cur)

	neu := testSession("b", "a", "2", true, true)
	if !r.Install(neu) {
		t.Fatal("replacement rejected")
	}
	if r.Get("b") != neu {
		t.Fatal("should have new")
	}
	if !cur.Closed() {
		t.Fatal("replaced session left open")
	}
}

func TestRosterRacePrefersSmallerDialer(t *testing.T) {
	r := NewRoster()
	cur := testSession("b", "a", "1", false, true)
	r.Install(cur)

	neu := testSession("b", "a", "2", true, true)
	if !r.Install(neu) {
		t.Fatal("preferred dialer rejected")
	}
	if r.Get("b") != neu {
		t.Fatal("preferred dialer should win")
	}
	if !cur.Closed() {
		t.Fatal("replaced session left open")
	}
}

func TestRosterReplaceDoesNotFireOnClose(t *testing.T) {
	r := NewRoster()
	fired := false
	cur := newSession("b", "a", "1", true, nil, slog.Default(), func(*Session) { fired = true })
	cur.healthy.Store(false)
	r.Install(cur)
	r.Install(testSession("b", "a", "2", true, true))
	if fired {
		t.Fatal("onClose ran for a session the roster replaced")
	}
}

func TestRosterHealthy(t *testing.T) {
	r := NewRoster()
	s := testSession("p", "me", "x:1", false, true)
	r.Install(s)
	sick := testSession("q", "me", "y:1", false, false)
	r.Install(sick)
	if got := r.Healthy(); len(got) != 1 || got[0] != s {
		t.Fatalf("%+v", got)
	}
	if !r.HasAddr("x:1") || r.HasAddr("y:1") {
		t.Fatal("HasAddr must report healthy sessions only")
	}
}

func TestPreferNewSession(t *testing.T) {
	outbound := &Session{nodeID: "b", localID: "a", dialer: true}
	inbound := &Session{nodeID: "b", localID: "a", dialer: false}
	if !preferNewSession(outbound, inbound) {
		t.Fatal("outbound from smaller id should prefer new")
	}
	if preferNewSession(inbound, outbound) {
		t.Fatal("inbound should not replace preferred outbound")
	}
}
