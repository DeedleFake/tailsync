package daemon

import "context"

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
