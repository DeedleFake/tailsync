package peer

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"deedles.dev/tailsync/internal/proto"
)

func TestManagerPersistentSessionAndStream(t *testing.T) {
	serverTLS := testTLS(t)

	pcA, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	portA := pcA.LocalAddr().(*net.UDPAddr).Port
	pcB, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	portB := pcB.LocalAddr().(*net.UDPAddr).Port

	addrA := net.JoinHostPort("127.0.0.1", itoa(portA))
	addrB := net.JoinHostPort("127.0.0.1", itoa(portB))

	ma, err := NewManager(Config{
		NodeID:            "node-a",
		Port:              portA,
		ServerTLS:         serverTLS,
		DialTimeout:       2 * time.Second,
		HandshakeTimeout:  2 * time.Second,
		HeartbeatInterval: time.Hour, // disable for test noise
		Candidates: func(ctx context.Context) []Candidate {
			return []Candidate{{Addr: addrB}}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ma.OnStream = func(ctx context.Context, s *Session, first proto.Message, stream net.Conn) {
		defer stream.Close()
		if first.Header.Type == proto.TypeNotify {
			_ = proto.Encode(stream, proto.NewNotifyOK("node-a", portA))
		}
	}
	if err := ma.AddPacketConn(pcA); err != nil {
		t.Fatal(err)
	}

	mb, err := NewManager(Config{
		NodeID:            "node-b",
		Port:              portB,
		ServerTLS:         serverTLS,
		DialTimeout:       2 * time.Second,
		HandshakeTimeout:  2 * time.Second,
		HeartbeatInterval: time.Hour,
		Candidates: func(ctx context.Context) []Candidate {
			return []Candidate{{Addr: addrA}}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mb.OnStream = func(ctx context.Context, s *Session, first proto.Message, stream net.Conn) {
		defer stream.Close()
		if first.Header.Type == proto.TypeNotify {
			_ = proto.Encode(stream, proto.NewNotifyOK("node-b", portB))
		}
	}
	if err := mb.AddPacketConn(pcB); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	ma.Start(ctx)
	mb.Start(ctx)
	defer ma.Close()
	defer mb.Close()

	// Wait for connection.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(ma.Sessions()) > 0 && len(mb.Sessions()) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(ma.Sessions()) == 0 {
		t.Fatal("a has no peers")
	}
	if len(mb.Sessions()) == 0 {
		t.Fatal("b has no peers")
	}

	// Notify stream on persistent session.
	sess := ma.Session("node-b")
	if sess == nil {
		// Might be connected under reverse if b dialed first and a's session is inbound.
		// Snapshot tells us the peer id.
		for _, s := range ma.Sessions() {
			sess = s
			break
		}
	}
	if sess == nil {
		t.Fatal("no session on a")
	}
	sctx, scancel := context.WithTimeout(ctx, 3*time.Second)
	defer scancel()
	stream, err := sess.OpenStream(sctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := proto.Encode(stream, proto.NewNotify("node-a", portA, nil)); err != nil {
		t.Fatal(err)
	}
	msg, err := proto.Decode(stream)
	_ = stream.Close()
	if err != nil {
		t.Fatal(err)
	}
	if msg.Header.Type != proto.TypeNotifyOK {
		t.Fatalf("got %q", msg.Header.Type)
	}

	// Second stream on same session (no re-Hello).
	stream2, err := sess.OpenStream(sctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := proto.Encode(stream2, proto.NewNotify("node-a", portA, nil)); err != nil {
		t.Fatal(err)
	}
	_, _ = proto.Decode(stream2)
	_ = stream2.Close()
}

// TestActivateIfCurrentRejectsNonCurrent covers the post-Install race path:
// activate must not report success for a session that is no longer roster current.
func TestActivateIfCurrentRejectsNonCurrent(t *testing.T) {
	r := NewRoster()
	m := &Manager{
		roster: r,
		log:    nil,
		cfg: Config{
			HeartbeatInterval: time.Hour,
			HeartbeatTimeout:  time.Second,
		},
		ctx: context.Background(),
	}
	s1 := newSession("b", "a", "", true, nil, slog.Default(), nil)
	s2 := newSession("b", "a", "", true, nil, slog.Default(), nil)
	if ok, _ := r.Install(s1); !ok {
		t.Fatal("install s1")
	}
	s1.markUnhealthy()
	ok, old := r.Install(s2)
	if !ok || old != s1 {
		t.Fatalf("replace: ok=%v old=%v", ok, old)
	}
	if m.activateIfCurrent(context.Background(), s1) {
		t.Fatal("must reject non-current session")
	}
	if !s1.Closed() {
		t.Fatal("discard should close non-current")
	}
	// Winner remains current and not closed by discard of loser.
	if r.Get("b") != s2 {
		t.Fatal("s2 should remain current")
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
