// Package peer implements persistent QUIC peer connections: shared UDP
// transports, connection-scoped Hello, roster coordination, and discovery.
package peer

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

// Manager owns the endpoint, roster, discovery, and connection lifecycle.
type Manager struct {
	cfg      Config
	endpoint *Endpoint
	roster   *Roster
	disc     *Discovery
	log      *slog.Logger

	// ResolveAddr optionally maps host:port to a concrete net.Addr (tsnet).
	// When nil, the address is parsed or resolved with the system resolver.
	ResolveAddr func(ctx context.Context, addr string) (net.Addr, error)

	// VerifyRemoteID optionally validates a Hello NodeID against the remote
	// UDP address (e.g. Tailscale WhoIs). When set, mismatched claims are
	// rejected. Plain/local tests leave this nil.
	VerifyRemoteID func(ctx context.Context, remoteAddr, claimedNodeID string) error

	// OnStream is invoked for each inbound application stream after the first
	// message has been decoded (Ping is handled internally).
	OnStream StreamHandler

	// OnPeerUp is called after a session is installed (inbound or outbound).
	OnPeerUp func(s *Session)

	mu     sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Config configures the peer manager. Zero durations and counts use defaults.
type Config struct {
	NodeID    string
	Port      int
	ServerTLS *tls.Config
	Logger    *slog.Logger

	DiscoveryConcurrency int
	DiscoveryInterval    time.Duration
	DialTimeout          time.Duration
	HandshakeTimeout     time.Duration
	HeartbeatInterval    time.Duration
	HeartbeatTimeout     time.Duration

	// Candidates returns host:port dial targets (status Online, pins).
	// Required for discovery.
	Candidates func(ctx context.Context) []string
}

func positive[T int | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

// NewManager builds a manager (does not start accept/discovery).
func NewManager(cfg Config) (*Manager, error) {
	if cfg.NodeID == "" {
		return nil, fmt.Errorf("node id is required")
	}
	if cfg.Port <= 0 {
		return nil, fmt.Errorf("port is required")
	}
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	cfg.DiscoveryConcurrency = positive(cfg.DiscoveryConcurrency, DefaultDiscoveryConcurrency)
	cfg.DiscoveryInterval = positive(cfg.DiscoveryInterval, DefaultDiscoveryInterval)
	cfg.DialTimeout = positive(cfg.DialTimeout, DefaultDialTimeout)
	cfg.HandshakeTimeout = positive(cfg.HandshakeTimeout, defaultHandshakeTimeout)
	cfg.HeartbeatInterval = positive(cfg.HeartbeatInterval, 20*time.Second)
	cfg.HeartbeatTimeout = positive(cfg.HeartbeatTimeout, 10*time.Second)

	ep, err := NewEndpoint(cfg.ServerTLS)
	if err != nil {
		return nil, err
	}
	m := &Manager{cfg: cfg, endpoint: ep, roster: NewRoster(), log: cfg.Logger}
	m.disc = newDiscovery(m.roster, cfg, m.dialAndInstall)
	return m, nil
}

// Endpoint returns the shared transport endpoint.
func (m *Manager) Endpoint() *Endpoint { return m.endpoint }

// AddPacketConn registers a shared UDP socket for listen+dial.
func (m *Manager) AddPacketConn(pc net.PacketConn) error {
	return m.endpoint.AddPacketConn(pc)
}

// Start begins accept and discovery loops. Call after adding PacketConns.
func (m *Manager) Start(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cancel != nil {
		return
	}
	m.ctx, m.cancel = context.WithCancel(ctx)
	runCtx := m.ctx
	m.wg.Go(func() { m.acceptLoop(runCtx) })
	m.wg.Go(func() { m.disc.Run(runCtx) })
}

// KickDiscovery requests a non-blocking discovery pass (coalesced).
func (m *Manager) KickDiscovery() { m.disc.Kick() }

// Sessions returns the healthy peer sessions.
func (m *Manager) Sessions() []*Session { return m.roster.Healthy() }

// Session returns the session for nodeID, if any.
func (m *Manager) Session(nodeID string) *Session { return m.roster.Get(nodeID) }

// Close stops loops, closes sessions, and shuts down the endpoint.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.cancel != nil {
		m.cancel()
	}
	m.mu.Unlock()
	m.roster.CloseAll()
	err := m.endpoint.Close()
	m.wg.Wait()
	return err
}

func (m *Manager) acceptLoop(ctx context.Context) {
	for {
		qconn, err := m.endpoint.Accept(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			m.log.Debug("accept quic", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		m.wg.Go(func() { m.handleInbound(ctx, qconn) })
	}
}

func (m *Manager) handleInbound(ctx context.Context, qconn *quic.Conn) {
	remote := qconn.RemoteAddr().String()

	// decide is advisory (TOCTOU); Install is authoritative for roster races.
	decide := func(remoteID string) bool {
		cur := m.roster.Get(remoteID)
		if cur == nil || !cur.Healthy() {
			return true
		}
		// Healthy existing: allow only if the remote is the preferred dialer.
		return PreferredDialer(m.cfg.NodeID, remoteID) == remoteID
	}
	verify := func(ctx context.Context, remoteID string) error {
		return m.verifyRemote(ctx, remote, remoteID)
	}
	remoteID, remotePort, accepted, err := inboundHandshake(
		ctx, qconn, m.cfg.NodeID, m.cfg.Port, m.cfg.HandshakeTimeout, decide, verify,
	)
	if err != nil {
		m.log.Debug("inbound handshake", "remote", remote, "err", err)
		_ = qconn.CloseWithError(1, "handshake failed")
		return
	}
	if !accepted {
		m.log.Debug("inbound rejected", "remote", remote, "remote_node", remoteID)
		_ = qconn.CloseWithError(0, "already connected")
		return
	}

	addr := dialBackAddr(remote, remotePort, m.cfg.Port)
	sess := newSession(remoteID, m.cfg.NodeID, addr, false, qconn, m.log, m.onSessionClose)
	if err := m.installAndActivate(ctx, sess); err != nil {
		return
	}
	m.peerUp(sess, "inbound")
}

func (m *Manager) peerUp(sess *Session, dir string) {
	m.log.Info("peer connected", "peer", sess.nodeID, "addr", sess.addr, "dir", dir)
	if m.OnPeerUp != nil {
		m.OnPeerUp(sess)
	}
}

func (m *Manager) dialAndInstall(ctx context.Context, target string) error {
	if m.roster.HasAddr(target) {
		return nil
	}
	qconn, err := m.dialQUIC(ctx, target)
	if err != nil {
		return err
	}
	// After installAndActivate, the session owns (and closes) qconn.
	ownConn := true
	defer func() {
		if ownConn {
			_ = qconn.CloseWithError(1, "dial failed")
		}
	}()

	remoteID, remotePort, err := outboundHandshake(ctx, qconn, m.cfg.NodeID, m.cfg.Port, m.cfg.HandshakeTimeout)
	if err != nil {
		if errors.Is(err, errAlreadyConnected) {
			m.log.Debug("peer already connected", "addr", target, "remote_node", remoteID)
		}
		return err
	}
	if err := m.verifyRemote(ctx, qconn.RemoteAddr().String(), remoteID); err != nil {
		return fmt.Errorf("outbound identity: %w", err)
	}

	addr := target
	if remotePort > 0 {
		if host, _, err := net.SplitHostPort(target); err == nil {
			addr = net.JoinHostPort(host, strconv.Itoa(remotePort))
		}
	}
	sess := newSession(remoteID, m.cfg.NodeID, addr, true, qconn, m.log, m.onSessionClose)
	ownConn = false
	if err := m.installAndActivate(ctx, sess); err != nil {
		return err
	}
	m.disc.clearBackoff(target)
	m.peerUp(sess, "outbound")
	return nil
}

// installAndActivate installs sess into the roster, tears down any replaced
// session, and starts serve/heartbeat only if sess is still the roster entry.
// On reject or lost race, sess is closed without roster onClose.
func (m *Manager) installAndActivate(ctx context.Context, sess *Session) error {
	ok, old := m.roster.Install(sess)
	if !ok {
		sess.setOnClose(nil)
		sess.Close()
		return errAlreadyConnected
	}
	if old != nil {
		old.setOnClose(nil)
		old.Close()
	}
	if !m.activateIfCurrent(ctx, sess) {
		return fmt.Errorf("session replaced during activate")
	}
	return nil
}

func (m *Manager) verifyRemote(ctx context.Context, remoteAddr, claimedNodeID string) error {
	if m.VerifyRemoteID == nil || claimedNodeID == "" {
		return nil
	}
	return m.VerifyRemoteID(ctx, remoteAddr, claimedNodeID)
}

func (m *Manager) dialQUIC(ctx context.Context, addr string) (*quic.Conn, error) {
	dctx, cancel := context.WithTimeout(ctx, m.cfg.DialTimeout)
	defer cancel()
	var raddr net.Addr
	var err error
	if m.ResolveAddr != nil {
		raddr, err = m.ResolveAddr(dctx, addr)
	} else {
		raddr, err = resolveUDPAddr(addr)
	}
	if err != nil {
		return nil, err
	}
	return m.endpoint.Dial(dctx, raddr)
}

// activateIfCurrent starts serve/heartbeat only if sess is still the roster
// entry (another install may have won the race after our Install returned).
// It re-checks after starting loops so a concurrent Install that replaced or
// closed sess cannot leave a dead session reported as active.
func (m *Manager) activateIfCurrent(ctx context.Context, sess *Session) bool {
	if !m.stillCurrent(sess) {
		m.discardSession(sess)
		return false
	}
	m.mu.Lock()
	runCtx := cmp.Or(m.ctx, ctx)
	m.mu.Unlock()
	if runCtx.Err() != nil || sess.Closed() {
		m.discardSession(sess)
		return false
	}
	sess.startServe(runCtx, m.OnStream)
	sess.startHeartbeat(runCtx, m.cfg.HeartbeatInterval, m.cfg.HeartbeatTimeout)
	if !m.stillCurrent(sess) || sess.Closed() {
		m.discardSession(sess)
		return false
	}
	return true
}

func (m *Manager) stillCurrent(sess *Session) bool {
	return m.roster.Get(sess.nodeID) == sess
}

// discardSession drops sess without firing roster onClose, removing it if it
// is still mapped so a closed session cannot linger in the roster.
func (m *Manager) discardSession(sess *Session) {
	sess.setOnClose(nil)
	m.roster.RemoveIfCurrent(sess)
	sess.Close()
}

func (m *Manager) onSessionClose(sess *Session) {
	if !m.roster.RemoveIfCurrent(sess) {
		return
	}
	m.log.Info("peer disconnected", "peer", sess.nodeID, "addr", sess.addr)
	// Re-enter discovery for this address after a short backoff.
	if sess.addr != "" {
		m.disc.softFail(sess.addr)
	}
}
