package peer

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

func testTLS(t *testing.T) *tls.Config {
	t.Helper()
	c, err := ServerTLS()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSharedTransportDialAndAccept(t *testing.T) {
	serverTLS := testTLS(t)

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := NewEndpoint(serverTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	if err := ep.AddPacketConn(pc); err != nil {
		t.Fatal(err)
	}
	addr := pc.LocalAddr()

	pc2, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep2, err := NewEndpoint(serverTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer ep2.Close()
	if err := ep2.AddPacketConn(pc2); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	type result struct {
		c   *quic.Conn
		err error
	}
	acc := make(chan result, 1)
	go func() {
		c, err := ep.Accept(ctx)
		acc <- result{c, err}
	}()

	conn, err := ep2.Dial(ctx, addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.CloseWithError(0, "")

	select {
	case r := <-acc:
		if r.err != nil {
			t.Fatalf("accept: %v", r.err)
		}
		defer r.c.CloseWithError(0, "")
	case <-ctx.Done():
		t.Fatal("accept timeout")
	}

	str, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := str.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	_ = str.Close()
}

func TestPickBindsByFamily(t *testing.T) {
	b4 := bind{localIP: net.ParseIP("127.0.0.1")}
	b6 := bind{localIP: net.ParseIP("::1")}
	bu := bind{localIP: nil}
	got := pickBindsByFamily([]bind{b6, b4, bu}, net.ParseIP("127.0.0.2"))
	if len(got) != 3 || got[0].localIP.To4() == nil {
		t.Fatalf("v4 first: %+v", got)
	}
	got = pickBindsByFamily([]bind{b4, b6}, net.ParseIP("::2"))
	if len(got) != 2 || got[0].localIP.To4() != nil {
		t.Fatalf("v6 first: %+v", got)
	}
}

func TestSessionDoesNotClosePacketConn(t *testing.T) {
	serverTLS := testTLS(t)
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := NewEndpoint(serverTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	if err := ep.AddPacketConn(pc); err != nil {
		t.Fatal(err)
	}
	addr := pc.LocalAddr()

	pc2, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep2, err := NewEndpoint(serverTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer ep2.Close()
	if err := ep2.AddPacketConn(pc2); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() {
		c, err := ep.Accept(ctx)
		if err != nil {
			return
		}
		sctx, scancel := context.WithTimeout(ctx, 2*time.Second)
		str, err := c.AcceptStream(sctx)
		scancel()
		if err == nil {
			str.CancelRead(0)
			_ = str.Close()
		}
		_ = c.CloseWithError(0, "done")
	}()

	conn, err := ep2.Dial(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	str, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sc := &streamConn{str: str, qconn: conn}
	_ = sc.Close()
	_ = conn.CloseWithError(0, "")

	go func() {
		c, err := ep.Accept(ctx)
		if err != nil {
			return
		}
		_ = c.CloseWithError(0, "")
	}()
	conn2, err := ep2.Dial(ctx, addr)
	if err != nil {
		t.Fatalf("second dial after session close: %v", err)
	}
	_ = conn2.CloseWithError(0, "")
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := pc.LocalAddr().(*net.UDPAddr).Port
	_ = pc.Close()
	return port
}

func TestEndpointPartialBind(t *testing.T) {
	port := freeUDPPort(t)
	good := fmt.Sprintf("127.0.0.1:%d", port)
	bad := fmt.Sprintf("203.0.113.1:%d", port)

	ep, err := NewEndpoint(testTLS(t))
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()

	pcGood, err := net.ListenPacket("udp", good)
	if err != nil {
		t.Fatal(err)
	}
	if err := ep.AddPacketConn(pcGood); err != nil {
		t.Fatal(err)
	}
	pcBad, err := net.ListenPacket("udp", bad)
	if err == nil {
		_ = ep.AddPacketConn(pcBad)
	}
	addrs := ep.LocalAddrs()
	if len(addrs) < 1 {
		t.Fatal("expected at least one bound address")
	}
}

func TestDialTimeoutViaEndpoint(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := NewEndpoint(testTLS(t))
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	if err := ep.AddPacketConn(pc); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = ep.Dial(ctx, &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 9})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected dial error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("dial took %v; expected fail within ~timeout", elapsed)
	}
}

func TestDialClosedPortFailsQuickly(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := pc.LocalAddr()
	_ = pc.Close()

	pc2, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := NewEndpoint(testTLS(t))
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	if err := ep.AddPacketConn(pc2); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = ep.Dial(ctx, addr)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected dial error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("closed-port dial took %v", elapsed)
	}
}

func TestNewEndpointRejectsTLSWithoutCertificate(t *testing.T) {
	if _, err := NewEndpoint(&tls.Config{}); err == nil {
		t.Fatal("endpoint accepted a server TLS config with no certificate")
	}
}
