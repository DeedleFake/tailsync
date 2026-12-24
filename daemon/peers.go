package daemon

import "context"

// discoveryCandidates builds dial targets for the peer discovery service.
// Explicit Config.Peers pins skip status discovery (test determinism / fixed
// dial lists). Pins do not bypass mesh trust: on host/tsnet, Hello still runs
// WhoIs + the compiled mesh gate. When Peers is empty, Online status peers that
// pass mesh trust are returned (untagged Self → same UserID; tagged Self →
// MeshTag; excludes self, sharees, Mullvad). Discovery skips empty and
// connected addresses itself.
func (d *Daemon) discoveryCandidates(ctx context.Context) []string {
	if len(d.cfg.Peers) > 0 {
		return d.cfg.Peers
	}
	addrs, err := d.listPeers(ctx)
	if err != nil {
		d.log.Debug("list status peers", "err", err)
		return nil
	}
	return addrs
}
