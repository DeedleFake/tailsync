package peer

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

func TestDialBackAddrUsesAdvertisedPort(t *testing.T) {
	got := dialBackAddr("127.0.0.1:54321", 19001, 5960)
	if got != "127.0.0.1:19001" {
		t.Fatalf("got %q", got)
	}
	got = dialBackAddr("100.64.0.2:9999", 0, 5960)
	if got != "100.64.0.2:5960" {
		t.Fatalf("got %q", got)
	}
	if dialBackAddr("not-a-hostport", 1, 2) != "" {
		t.Fatal("expected empty for bad remote")
	}
}

func quicPair(t *testing.T) (client, server *quic.Conn) {
	t.Helper()
	ctx := t.Context()
	newEP := func() (*Endpoint, net.Addr) {
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ep, err := NewEndpoint(testTLS(t))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ep.Close() })
		if err := ep.AddPacketConn(pc); err != nil {
			t.Fatal(err)
		}
		return ep, pc.LocalAddr()
	}
	srv, addr := newEP()
	cli, _ := newEP()

	accepted := make(chan *quic.Conn, 1)
	go func() {
		c, err := srv.Accept(ctx)
		if err != nil {
			close(accepted)
			return
		}
		accepted <- c
	}()
	client, err := cli.Dial(ctx, addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server, ok := <-accepted
	if !ok {
		t.Fatal("accept failed")
	}
	return client, server
}

func TestInboundHandshakeVerifyFailureNeverSendsHelloOK(t *testing.T) {
	client, server := quicPair(t)
	errMismatch := errors.New("identity mismatch")

	type inboundResult struct {
		accepted bool
		err      error
	}
	inbound := make(chan inboundResult, 1)
	go func() {
		_, _, accepted, err := inboundHandshake(t.Context(), server, "node-a", 1, 2*time.Second,
			func(string) bool { return true },
			func(context.Context, string) error { return errMismatch },
		)
		inbound <- inboundResult{accepted, err}
	}()

	if _, _, err := outboundHandshake(t.Context(), client, "node-b", 2, 2*time.Second); err == nil {
		t.Fatal("dialer completed the handshake with a peer whose identity check failed")
	}
	r := <-inbound
	if r.accepted || !errors.Is(r.err, errMismatch) {
		t.Fatalf("inbound accepted=%v err=%v", r.accepted, r.err)
	}
}
