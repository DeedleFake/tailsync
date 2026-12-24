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
		if selfDNS != "" && dns != "" {
			if strings.EqualFold(dns, selfDNS) || strings.HasPrefix(strings.ToLower(dns), strings.ToLower(selfDNS)+".") {
				continue
			}
		}
		addrs = append(addrs, net.JoinHostPort(host, portStr))
	}
	return addrs
}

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
	if d.cfg.NetMode != NetModePlain {
		m.VerifyRemoteID = d.verifyPeerNodeID
	}
	return m, nil
}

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
		if strings.HasPrefix(c, want+".") {
			return true
		}
	}
	return false
}

func (d *Daemon) startMesh(ctx context.Context, kind string, addrs []string, listen func(string) (net.PacketConn, error)) (bound, skipped []string, err error) {
	m, err := d.newMesh()
	if err != nil {
		return nil, nil, err
	}
	if s := d.server; s != nil {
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

	if mon, ok := s.Sys().NetMon.GetOK(); ok && mon != nil {
		d.setInjectNetChange(mon.InjectEvent)
		mon.InjectEvent()
	}

	// tsnet.ListenPacket requires a concrete IP (not ":port").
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

func (d *Daemon) closeMesh() {
	if d.mesh != nil {
		_ = d.mesh.Close()
		d.mesh = nil
	}
}

func (d *Daemon) closeNetworkBackend() {
	d.setInjectNetChange(nil)
	d.closeMesh()
	if d.server != nil {
		_ = d.server.Close()
		d.server = nil
	}
	d.local = nil
	d.meshGate.Store(nil)
}

func (d *Daemon) refreshMeshGateFromSelf(self *ipnstate.PeerStatus) (meshGate, error) {
	g, err := newMeshGate(meshIdentityFromPeerStatus(self), d.cfg.MeshTag)
	if err != nil {
		d.meshGate.Store(nil)
		return meshGate{}, err
	}
	d.meshGate.Store(&g)
	return g, nil
}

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
		addrs = filterSelfHostname(addrs, d.cfg.Hostname)
	}
	return addrs, nil
}
