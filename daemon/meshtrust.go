package daemon

import (
	"fmt"
	"slices"
	"strings"

	"tailscale.com/client/tailscale/apitype"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/tailcfg"
)

// mullvadExitNodeTag is the ACL tag Tailscale applies to Mullvad VPN exit-node
// peers. Those peers appear Online on the tailnet but never run tailsync.
const mullvadExitNodeTag = "tag:mullvad-exit-node"

const mullvadDNSSuffix = "mullvad.ts.net"

func isMullvadDNSName(dns string) bool {
	dns = strings.ToLower(strings.TrimSuffix(dns, "."))
	return dns == mullvadDNSSuffix || strings.HasSuffix(dns, "."+mullvadDNSSuffix)
}

func isMullvadIdentity(tags []string, dns string) bool {
	if slices.Contains(tags, mullvadExitNodeTag) {
		return true
	}
	return isMullvadDNSName(dns)
}

func parseMeshTag(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return "", nil
	}
	if err := tailcfg.CheckTag(s); err != nil {
		return "", fmt.Errorf("mesh tag %q: %w", s, err)
	}
	return s, nil
}

func checkSelfMeshTagConfig(self meshIdentity, meshTag string) error {
	if !self.tagged() {
		if meshTag != "" {
			return fmt.Errorf("this machine is untagged; omit -mesh-tag (or Config.MeshTag)")
		}
		return nil
	}
	if meshTag == "" {
		return fmt.Errorf("this machine is tagged; set -mesh-tag (or Config.MeshTag) to a tag this node has")
	}
	if !slices.Contains(self.tags, meshTag) {
		return fmt.Errorf("this machine is tagged but does not have mesh tag %q (has %v)", meshTag, self.tags)
	}
	return nil
}

type meshIdentity struct {
	user   tailcfg.UserID
	sharee bool
	tags   []string
	dns    string
}

func (id meshIdentity) tagged() bool {
	return len(id.tags) > 0
}

func meshIdentityFromPeerStatus(p *ipnstate.PeerStatus) meshIdentity {
	if p == nil {
		return meshIdentity{}
	}
	id := meshIdentity{
		user:   p.UserID,
		sharee: p.ShareeNode,
		dns:    p.DNSName,
	}
	if p.Tags != nil && p.Tags.Len() > 0 {
		id.tags = slices.Clone(p.Tags.AsSlice())
	}
	return id
}

func meshIdentityFromWhoIs(who *apitype.WhoIsResponse) (id meshIdentity, ok bool) {
	if who == nil || who.Node == nil {
		return meshIdentity{}, false
	}
	n := who.Node
	if !n.Hostinfo.Valid() {
		return meshIdentity{}, false
	}
	return meshIdentity{
		user:   n.User,
		dns:    n.Name,
		tags:   slices.Clone(n.Tags),
		sharee: n.Hostinfo.ShareeNode(),
	}, true
}

type meshGate struct {
	requireTag string
	user       tailcfg.UserID
}

func newMeshGate(self meshIdentity, meshTag string) (meshGate, error) {
	if err := checkSelfMeshTagConfig(self, meshTag); err != nil {
		return meshGate{}, err
	}
	if self.tagged() {
		return meshGate{requireTag: meshTag}, nil
	}
	return meshGate{user: self.user}, nil
}

func (g meshGate) allows(peer meshIdentity) bool {
	if peer.sharee || isMullvadIdentity(peer.tags, peer.dns) {
		return false
	}
	if g.requireTag != "" {
		return slices.Contains(peer.tags, g.requireTag)
	}
	if g.user == 0 || peer.user == 0 {
		return false
	}
	return peer.user == g.user
}
