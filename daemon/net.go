package daemon

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"tailscale.com/client/local"
	"tailscale.com/client/tailscale/apitype"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/tsnet"

	"deedles.dev/tailsync/internal/peer"
)

// NetMode selects how the daemon attaches to the network.
type NetMode int

const (
	// NetModeHost uses the system tailscaled via LocalAPI (default).
	// Traffic stays on the host Tailscale identity; no extra node is registered.
	NetModeHost NetMode = iota
	// NetModeTSNet runs an embedded tsnet node (registers as a separate machine).
	NetModeTSNet
	// NetModePlain uses plain QUIC (UDP) on ListenHost (tests only).
	NetModePlain
)

func (m NetMode) String() string {
	switch m {
	case NetModeHost:
		return "host"
	case NetModeTSNet:
		return "tsnet"
	case NetModePlain:
		return "plain"
	default:
		return fmt.Sprintf("NetMode(%d)", int(m))
	}
}

// bindAddrsFromTailscaleIPs builds host:port listen addresses for each Tailscale IP.
// Both IPv4 and IPv6 addresses are included so dual-stack peers can connect.
func bindAddrsFromTailscaleIPs(ips []netip.Addr, port int) []string {
	var out []string
	portStr := strconv.Itoa(port)
	for _, ip := range ips {
		if !ip.IsValid() {
			continue
		}
		out = append(out, net.JoinHostPort(ip.String(), portStr))
	}
	return out
}

// nodeIDFromSelf picks a stable protocol node identity from LocalAPI Self.
// Preference: MagicDNS name, then HostName, then StableID.
func nodeIDFromSelf(self *ipnstate.PeerStatus) string {
	if self == nil {
		return ""
	}
	if dns := strings.TrimSuffix(self.DNSName, "."); dns != "" {
		return dns
	}
	if self.HostName != "" {
		return self.HostName
	}
	return string(self.ID)
}

// peersFromStatus returns dial addresses (host:port) for online mesh peers
// excluding self. Prefers the first Tailscale IP for reliable dialing with the
// host net stack (does not depend on MagicDNS); falls back to MagicDNS when no
// IP is known.
//
// Trust uses the compiled gate (same UserID or MeshTag; never sharees/Mullvad).
// Callers build g with newMeshGate from the same Status Self. Missing Self
// yields nil.
//
// Self exclusion uses StableID and MagicDNS equality only (not HostName), so
// distinct nodes that share an OS hostname are still discovered.
func peersFromStatus(st *ipnstate.Status, port int, g meshGate) []string {
	if st == nil || st.Self == nil {
		return nil
	}
	self := st.Self
	selfStable := string(self.ID)
	selfDNS := strings.TrimSuffix(self.DNSName, ".")
	portStr := strconv.Itoa(port)
	var addrs []string
	for _, p := range st.Peer {
		if p == nil || !p.Online {
			continue
		}
		if selfStable != "" && string(p.ID) == selfStable {
			continue
		}
		if !g.allows(meshIdentityFromPeerStatus(p)) {
			continue
		}
		dns := strings.TrimSuffix(p.DNSName, ".")
		// Prefer Tailscale IP so host-mode dial works without MagicDNS.
		host := ""
		if len(p.TailscaleIPs) > 0 {
			host = p.TailscaleIPs[0].String()
		}
		if host == "" {
			host = dns
		}
		if host == "" {
			continue
		}
		// Skip ourselves by MagicDNS when present (StableID is primary).
		if selfDNS != "" && dns != "" {
			if strings.EqualFold(dns, selfDNS) || strings.HasPrefix(strings.ToLower(dns), strings.ToLower(selfDNS)+".") {
				continue
			}
		}
		addrs = append(addrs, net.JoinHostPort(host, portStr))
	}
	return addrs
}

// filterSelfHostname drops addresses that clearly refer to the local tsnet hostname.
func filterSelfHostname(addrs []string, hostname string) []string {
	if hostname == "" {
		return addrs
	}
	self := strings.ToLower(hostname)
	var out []string
	for _, a := range addrs {
		host, _, err := net.SplitHostPort(a)
		if err != nil {
			host = a
		}
		h := strings.ToLower(host)
		if h == self || strings.HasPrefix(h, self+".") {
			continue
		}
		out = append(out, a)
	}
	return out
}

func (d *Daemon) listen(ctx context.Context) error {
	switch d.cfg.NetMode {
	case NetModePlain:
		return d.listenPlain(ctx)
	case NetModeTSNet:
		return d.listenTSNet(ctx)
	default:
		return d.listenHost(ctx)
	}
}

func (d *Daemon) newMesh() (*peer.Manager, error) {
	m, err := peer.NewManager(peer.Config{
		NodeID:               d.nodeID,
		Port:                 d.cfg.Port,
		ServerTLS:            d.quicTLS,
		Logger:               d.log,
		DiscoveryConcurrency: d.cfg.DiscoveryConcurrency,
		DialTimeout:          d.cfg.DialTimeout,
		HeartbeatInterval:    d.cfg.HeartbeatInterval,
		Candidates:           d.discoveryCandidates,
	})
	if err != nil {
		return nil, err
	}
	m.OnStream = d.onPeerStream
	m.OnPeerUp = func(s *peer.Session) {
		d.requestPull()
	}
	// Bind Hello NodeID to Tailscale identity for host/tsnet (not plain tests).
	if d.cfg.NetMode != NetModePlain {
		m.VerifyRemoteID = d.verifyPeerNodeID
	}
	return m, nil
}

// verifyPeerNodeID checks that claimed Hello NodeID matches Tailscale WhoIs for
// remoteAddr and that the peer passes the compiled mesh gate (same UserID or
// MeshTag; rejects sharees and Mullvad). Prevents roster hijack under
// skip-verify TLS and blocks wrong-identity nodes even when their Hello names
// match wire identity.
//
// Uses the last mesh gate from listen / status discovery. If none is cached
// yet, loads Self once via StatusWithoutPeers and stores the gate.
func (d *Daemon) verifyPeerNodeID(ctx context.Context, remoteAddr, claimed string) error {
	lc, err := d.localClient()
	if err != nil {
		return err
	}
	who, err := lc.WhoIs(ctx, remoteAddr)
	if err != nil {
		return fmt.Errorf("whois %s: %w", remoteAddr, err)
	}
	if who == nil || who.Node == nil {
		return fmt.Errorf("whois %s: empty node", remoteAddr)
	}
	if !claimedMatchesWhoIs(claimed, who) {
		return fmt.Errorf("hello node id %q does not match tailscale peer at %s", claimed, remoteAddr)
	}
	g, err := d.meshGateForHello(ctx, lc)
	if err != nil {
		return err
	}
	pid, ok := meshIdentityFromWhoIs(who)
	if !ok || !g.allows(pid) {
		return fmt.Errorf("peer at %s is not a trusted mesh peer", remoteAddr)
	}
	return nil
}

// meshGateForHello returns the cached mesh gate, or builds one from Self when
// the cache is empty (first Hello before a discovery refresh, or pin-only
// Peers with no listPeers). Does not re-fetch Self when a gate is already stored.
func (d *Daemon) meshGateForHello(ctx context.Context, lc *local.Client) (meshGate, error) {
	if g := d.meshGate.Load(); g != nil {
		return *g, nil
	}
	st, err := lc.StatusWithoutPeers(ctx)
	if err != nil {
		return meshGate{}, fmt.Errorf("status: %w", err)
	}
	if st == nil || st.Self == nil {
		return meshGate{}, fmt.Errorf("cannot determine local tailscale identity")
	}
	g, err := newMeshGate(meshIdentityFromPeerStatus(st.Self), d.cfg.MeshTag)
	if err != nil {
		return meshGate{}, err
	}
	d.meshGate.Store(&g)
	return g, nil
}

// localClient returns the LocalAPI client for host or tsnet mode.
func (d *Daemon) localClient() (*local.Client, error) {
	switch d.cfg.NetMode {
	case NetModeTSNet:
		if d.server == nil {
			return nil, fmt.Errorf("tsnet not started")
		}
		return d.server.LocalClient()
	case NetModeHost:
		if d.local != nil {
			return d.local, nil
		}
		return &local.Client{}, nil
	default:
		return nil, fmt.Errorf("no local client in %s mode", d.cfg.NetMode)
	}
}

// claimedMatchesWhoIs reports whether claimed Hello NodeID matches a canonical
// identity for the Tailscale peer. Matching is exact on MagicDNS FQDN (no
// trailing dot), StableID, HostName, or ComputedName. A short claim may match
// only as the first label of the peer FQDN (want + "." prefix of c), not the
// reverse (which would allow multi-identity extensions of a short local id).
func claimedMatchesWhoIs(claimed string, who *apitype.WhoIsResponse) bool {
	if claimed == "" || who == nil || who.Node == nil {
		return false
	}
	want := strings.ToLower(strings.TrimSuffix(claimed, "."))
	n := who.Node
	candidates := []string{
		strings.TrimSuffix(n.Name, "."),
		string(n.StableID),
	}
	if n.Hostinfo.Valid() {
		if hn := n.Hostinfo.Hostname(); hn != "" {
			candidates = append(candidates, hn)
		}
	}
	if cn := n.ComputedName; cn != "" {
		candidates = append(candidates, cn)
	}
	for _, c := range candidates {
		c = strings.ToLower(strings.TrimSuffix(c, "."))
		if c == "" {
			continue
		}
		if c == want {
			return true
		}
		// Short claim "peer" matches FQDN "peer.tailnet.ts.net" only.
		if strings.HasPrefix(c, want+".") {
			return true
		}
	}
	return false
}

// startMesh builds the peer manager, binds each address with listen, and
// starts the manager. Addresses that fail to bind are skipped with a warning.
func (d *Daemon) startMesh(ctx context.Context, kind string, addrs []string, listen func(string) (net.PacketConn, error)) (bound, skipped []string, err error) {
	m, err := d.newMesh()
	if err != nil {
		return nil, nil, err
	}
	if s := d.server; s != nil {
		// Name resolution via LocalAPI (MagicDNS), not system DNS.
		m.ResolveAddr = func(ctx context.Context, addr string) (net.Addr, error) {
			return resolveTSNetUDPAddr(ctx, s, addr)
		}
	}
	var errs []error
	for _, a := range addrs {
		pc, err := listen(a)
		if err == nil {
			err = m.AddPacketConn(pc)
		}
		if err != nil {
			skipped = append(skipped, a)
			errs = append(errs, err)
			continue
		}
		bound = append(bound, a)
	}
	if len(bound) == 0 {
		_ = m.Close()
		return nil, skipped, errors.Join(errs...)
	}
	for _, a := range skipped {
		d.log.Warn("could not bind "+kind+" address; continuing with others", "addr", a)
	}
	m.Start(ctx)
	d.mesh = m
	return bound, skipped, nil
}

func listenUDP(addr string) (net.PacketConn, error) { return net.ListenPacket("udp", addr) }

func (d *Daemon) listenPlain(ctx context.Context) error {
	d.nodeID = cmp.Or(d.cfg.Hostname, d.nodeID)
	addr := net.JoinHostPort(d.cfg.ListenHost, strconv.Itoa(d.cfg.Port))
	if _, _, err := d.startMesh(ctx, "plain", []string{addr}, listenUDP); err != nil {
		return fmt.Errorf("listen udp %s: %w", addr, err)
	}
	d.log.Info("listening (plain QUIC)", "addrs", d.mesh.Endpoint().LocalAddrs(), "mode", NetModePlain.String())
	return nil
}

// selfIPs returns the local Tailscale IPs from status.
func selfIPs(st *ipnstate.Status) []netip.Addr {
	if st.Self != nil && len(st.Self.TailscaleIPs) > 0 {
		return st.Self.TailscaleIPs
	}
	return st.TailscaleIPs
}

func (d *Daemon) listenTSNet(ctx context.Context) (err error) {
	tsnetDir := filepath.Join(d.cfg.StateDir, "tsnet")
	if err := os.MkdirAll(tsnetDir, 0o700); err != nil {
		return fmt.Errorf("create tsnet state dir: %w", err)
	}
	// Android-only: avoid logpolicy.LogsDir panic when default cache/state
	// paths are unusable. Non-Android keeps Tailscale's normal log dirs;
	// existing TS_LOGS_DIR is never overwritten.
	if err := ensureAndroidTSLogsDir(d.cfg.StateDir, d.log); err != nil {
		return err
	}

	s := &tsnet.Server{
		Dir:      tsnetDir,
		Hostname: d.cfg.Hostname,
		AuthKey:  d.cfg.AuthKey,
		Logf: func(format string, args ...any) {
			d.log.Debug(fmt.Sprintf(format, args...), "component", "tsnet")
		},
		// UserLogf surfaces AuthURL and other user-facing tsnet messages
		// (CLI sees login URLs at Info without scraping Debug backend logs).
		UserLogf: func(format string, args ...any) {
			d.log.Info(fmt.Sprintf(format, args...), "component", "tsnet")
		},
	}
	d.server = s
	defer func() {
		if err != nil {
			d.setInjectNetChange(nil)
			_ = s.Close()
			d.server = nil
		}
	}()

	// Watch for interactive login URLs while Up blocks on Running. Join the
	// watcher before continuing so LocalClient use and OnAuthURL cannot race
	// tsnet shutdown or fire after bring-up completes.
	stopAuthWatch := func() {}
	if d.cfg.OnAuthURL != nil {
		watchCtx, cancel := context.WithCancel(ctx)
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			d.watchTSNetAuthURL(watchCtx, s, newAuthURLTracker(d.cfg.OnAuthURL))
		}()
		stopAuthWatch = func() {
			cancel()
			<-watchDone
		}
	}
	_, err = s.Up(ctx)
	stopAuthWatch()
	if err != nil {
		return fmt.Errorf("tsnet up: %w", err)
	}

	// Let Android (and other hosts) inject netmon events after route updates.
	// The catch-up InjectEvent re-reads the host snapshot: a mid-Up
	// NotifyNetworkChange is a no-op while injectNetChange is still nil, and
	// NetMon may have polled an older list during Up.
	if mon, ok := s.Sys().NetMon.GetOK(); ok && mon != nil {
		d.setInjectNetChange(mon.InjectEvent)
		mon.InjectEvent()
	}

	// tsnet.ListenPacket requires a concrete IP (not ":port"). Prefer Self IPs.
	lc, err := s.LocalClient()
	if err != nil {
		return fmt.Errorf("tsnet local client: %w", err)
	}
	st, err := lc.Status(ctx)
	if err != nil {
		return fmt.Errorf("tsnet status: %w", err)
	}
	ips := selfIPs(st)
	if len(ips) == 0 {
		return fmt.Errorf("tsnet: no Tailscale IPs after up")
	}
	if _, err := d.refreshMeshGateFromSelf(st.Self); err != nil {
		return err
	}
	d.nodeID = d.cfg.Hostname

	addrs := bindAddrsFromTailscaleIPs(ips, d.cfg.Port)
	bound, skipped, err := d.startMesh(ctx, "tsnet", addrs, func(a string) (net.PacketConn, error) {
		return s.ListenPacket("udp", a)
	})
	if err != nil {
		return fmt.Errorf("tsnet quic listen failed on all addresses %v: %w", addrs, err)
	}
	d.log.Info("listening on tailnet (tsnet QUIC)",
		"addrs", bound,
		"skipped", skipped,
		"hostname", d.cfg.Hostname,
		"mode", NetModeTSNet.String(),
	)
	return nil
}

// ensureAndroidTSLogsDir points Tailscale logpolicy at a writable directory under
// stateDir on Android only. ipnlocal/sockstatlog calls logpolicy.LogsDir during
// backend start; without a safe path it panics ("no safe place found to store
// log state"). Java Os.setenv is not always visible to the Go runtime, so we
// set the env from Go.
//
// No-op on non-Android platforms so desktop/server tsnet keeps default log
// locations. No-op when TS_LOGS_DIR is already set so hosts can override.
func ensureAndroidTSLogsDir(stateDir string, log *slog.Logger) error {
	if runtime.GOOS != "android" {
		return nil
	}
	if os.Getenv("TS_LOGS_DIR") != "" {
		return nil
	}
	logsDir := filepath.Join(stateDir, "tsnet-logs")
	if err := os.MkdirAll(logsDir, 0o700); err != nil {
		return fmt.Errorf("create tsnet logs dir: %w", err)
	}
	if err := os.Setenv("TS_LOGS_DIR", logsDir); err != nil {
		if log != nil {
			log.Warn("set TS_LOGS_DIR", "err", err, "dir", logsDir)
		}
		return nil
	}
	if log != nil {
		log.Info("tsnet log dir", "dir", logsDir, "component", "tsnet")
	}
	return nil
}

func (d *Daemon) listenHost(ctx context.Context) error {
	lc := &local.Client{}
	d.local = lc

	st, err := lc.Status(ctx)
	if err != nil {
		return fmt.Errorf("local tailscaled status: %w (is tailscaled running? use -tsnet for an embedded node, or -plain for local tests)", err)
	}
	if st.BackendState != "" && st.BackendState != "Running" {
		return fmt.Errorf("tailscaled is not running (state %q); start Tailscale or use -tsnet / -plain", st.BackendState)
	}
	addrs := bindAddrsFromTailscaleIPs(selfIPs(st), d.cfg.Port)
	if len(addrs) == 0 {
		return fmt.Errorf("no Tailscale IPs on this node; is tailscaled logged in? use -tsnet or -plain as alternatives")
	}

	// Protocol identity always comes from host Tailscale node (overwrites -hostname).
	id := nodeIDFromSelf(st.Self)
	if id == "" {
		return fmt.Errorf("could not determine host Tailscale identity from LocalAPI")
	}
	d.nodeID = id
	d.cfg.Hostname = id

	if _, err := d.refreshMeshGateFromSelf(st.Self); err != nil {
		return err
	}
	bound, skipped, err := d.startMesh(ctx, "Tailscale", addrs, listenUDP)
	if err != nil {
		return fmt.Errorf("listen on Tailscale IPs failed for all addresses %v: %w", addrs, err)
	}
	d.log.Info("listening on host tailnet (QUIC)",
		"addrs", bound,
		"skipped", skipped,
		"hostname", d.nodeID,
		"mode", NetModeHost.String(),
		"backend", st.BackendState,
	)
	return nil
}

// closeMesh stops the peer manager (accept, discovery, sessions). Idempotent.
// Call before waiting on stream/pull/notify wait groups so handlers observe
// closed connections rather than racing root teardown.
func (d *Daemon) closeMesh() {
	if d.mesh != nil {
		_ = d.mesh.Close()
		d.mesh = nil
	}
}

// closeNetworkBackend tears down tsnet/local clients after mesh and workers.
func (d *Daemon) closeNetworkBackend() {
	d.setInjectNetChange(nil)
	// Mesh may already be closed; ensure nil.
	d.closeMesh()
	if d.server != nil {
		_ = d.server.Close()
		d.server = nil
	}
	d.local = nil
	d.meshGate.Store(nil)
}

// refreshMeshGateFromSelf compiles and stores the mesh gate from Self.
// On config/identity failure clears the cache so Hello fails closed until a
// later successful refresh.
func (d *Daemon) refreshMeshGateFromSelf(self *ipnstate.PeerStatus) (meshGate, error) {
	g, err := newMeshGate(meshIdentityFromPeerStatus(self), d.cfg.MeshTag)
	if err != nil {
		d.meshGate.Store(nil)
		return meshGate{}, err
	}
	d.meshGate.Store(&g)
	return g, nil
}

// listPeers returns online discovery peers from Tailscale status that pass
// mesh trust (see peersFromStatus / meshGate). Refreshes the stored mesh gate
// from Self on each successful status so Hello tracks Self tag/UserID changes.
func (d *Daemon) listPeers(ctx context.Context) ([]string, error) {
	if d.cfg.NetMode == NetModePlain || (d.cfg.NetMode == NetModeTSNet && d.server == nil) {
		return nil, nil
	}
	lc, err := d.localClient()
	if err != nil {
		return nil, err
	}
	st, err := lc.Status(ctx)
	if err != nil {
		return nil, err
	}
	g, err := d.refreshMeshGateFromSelf(st.Self)
	if err != nil {
		return nil, err
	}
	addrs := peersFromStatus(st, d.cfg.Port, g)
	if d.cfg.NetMode == NetModeTSNet {
		// Also skip by configured tsnet hostname (Self may use a different DNS form).
		addrs = filterSelfHostname(addrs, d.cfg.Hostname)
	}
	return addrs, nil
}
