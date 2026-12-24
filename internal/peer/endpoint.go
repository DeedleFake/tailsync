package peer

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

// DefaultMaxIncomingStreams allows concurrent op streams (notify, pull, heartbeat).
// Inbound heavy serve work is also capped by the daemon serveSem.
const DefaultMaxIncomingStreams = 32

// Endpoint owns one or more shared UDP PacketConns, each wrapped in a
// quic-go Transport so Listen and Dial share the same socket. Sessions must
// never close the PacketConn; only Endpoint.Close does.
type Endpoint struct {
	serverTLS *tls.Config
	clientTLS *tls.Config
	quicConf  *quic.Config

	mu     sync.Mutex
	binds  []bind
	closed bool

	acceptCh chan acceptResult
	acceptWG sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
}

type bind struct {
	pc        net.PacketConn
	transport *quic.Transport
	listener  *quic.Listener
	localIP   net.IP // may be nil if unspecified
}

type acceptResult struct {
	conn *quic.Conn
	err  error
}

// NewEndpoint builds an endpoint. serverTLS must include certificates.
func NewEndpoint(serverTLS *tls.Config) (*Endpoint, error) {
	if serverTLS == nil {
		return nil, fmt.Errorf("nil server tls config")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Endpoint{
		serverTLS: serverTLS.Clone(),
		clientTLS: clientTLS(),
		quicConf: &quic.Config{
			MaxIdleTimeout:     10 * time.Minute,
			KeepAlivePeriod:    30 * time.Second,
			MaxIncomingStreams: DefaultMaxIncomingStreams,
		},
		acceptCh: make(chan acceptResult),
		ctx:      ctx,
		cancel:   cancel,
	}, nil
}

// AddPacketConn registers pc for shared listen+dial and starts accepting QUIC
// connections. The endpoint owns pc and closes it on Close.
func (e *Endpoint) AddPacketConn(pc net.PacketConn) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		_ = pc.Close()
		return net.ErrClosed
	}

	tr := &quic.Transport{Conn: pc}
	ln, err := tr.Listen(e.serverTLS, e.quicConf)
	if err != nil {
		_ = tr.Close()
		_ = pc.Close()
		return fmt.Errorf("quic listen: %w", err)
	}
	b := bind{pc: pc, transport: tr, listener: ln, localIP: addrIP(pc.LocalAddr())}
	e.binds = append(e.binds, b)
	e.acceptWG.Go(func() { e.acceptLoop(b) })
	return nil
}

func addrIP(a net.Addr) net.IP {
	switch a := a.(type) {
	case nil:
		return nil
	case *net.UDPAddr:
		return a.IP
	default:
		host, _, err := net.SplitHostPort(a.String())
		if err != nil {
			return net.ParseIP(a.String())
		}
		return net.ParseIP(host)
	}
}

func (e *Endpoint) acceptLoop(b bind) {
	for {
		conn, err := b.listener.Accept(e.ctx)
		if err != nil {
			if e.ctx.Err() != nil || errors.Is(err, quic.ErrServerClosed) || errors.Is(err, net.ErrClosed) {
				return
			}
			// Permanent listener failure: report it and stop this loop only.
			select {
			case e.acceptCh <- acceptResult{err: err}:
			case <-e.ctx.Done():
			}
			return
		}
		select {
		case e.acceptCh <- acceptResult{conn: conn}:
		case <-e.ctx.Done():
			_ = conn.CloseWithError(0, "shutdown")
			return
		}
	}
}

// Accept returns the next inbound QUIC connection.
func (e *Endpoint) Accept(ctx context.Context) (*quic.Conn, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.ctx.Done():
		return nil, net.ErrClosed
	case r := <-e.acceptCh:
		if r.err != nil {
			return nil, r.err
		}
		if e.ctx.Err() != nil {
			_ = r.conn.CloseWithError(0, "shutdown")
			return nil, net.ErrClosed
		}
		return r.conn, nil
	}
}

// Dial opens a QUIC connection to raddr using a family-matched shared
// transport. The returned connection does not own the PacketConn.
func (e *Endpoint) Dial(ctx context.Context, raddr net.Addr) (*quic.Conn, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, net.ErrClosed
	}
	binds := pickBindsByFamily(e.binds, addrIP(raddr))
	e.mu.Unlock()
	if len(binds) == 0 {
		return nil, fmt.Errorf("no local transport for dial %s", raddr)
	}
	var lastErr error
	for _, b := range binds {
		conn, err := b.transport.Dial(ctx, raddr, e.clientTLS, e.quicConf)
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

func pickBindsByFamily(binds []bind, remote net.IP) []bind {
	if remote == nil {
		return binds
	}
	remote4 := remote.To4() != nil
	var same, other []bind
	for _, b := range binds {
		// Unspecified / dual-stack binds are tried after family-matched ones.
		if b.localIP != nil && !b.localIP.IsUnspecified() && (b.localIP.To4() != nil) == remote4 {
			same = append(same, b)
		} else {
			other = append(other, b)
		}
	}
	return append(same, other...)
}

func resolveUDPAddr(addr string) (*net.UDPAddr, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("split addr %s: %w", addr, err)
	}
	// Prefer literal parse (no DNS) for Tailscale IPs and localhost tests.
	if ip := net.ParseIP(host); ip != nil {
		p, err := net.LookupPort("udp", port)
		if err != nil {
			return nil, fmt.Errorf("port %s: %w", port, err)
		}
		return &net.UDPAddr{IP: ip, Port: p}, nil
	}
	return net.ResolveUDPAddr("udp", addr)
}

// LocalAddrs returns bound listen addresses.
func (e *Endpoint) LocalAddrs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, 0, len(e.binds))
	for _, b := range e.binds {
		out = append(out, b.listener.Addr().String())
	}
	return out
}

// Close stops accepting, closes transports and owned PacketConns.
func (e *Endpoint) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	binds := e.binds
	e.binds = nil
	e.mu.Unlock()

	e.cancel()
	var errs []error
	for _, b := range binds {
		// Transport.Close does not close an externally supplied PacketConn.
		errs = append(errs, b.listener.Close(), b.transport.Close(), b.pc.Close())
	}
	e.acceptWG.Wait()
	return errors.Join(errs...)
}
