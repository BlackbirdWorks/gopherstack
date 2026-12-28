package identitystore

import (
	"context"
	"net"
	"net/netip"
)

// NetworkConfigurationFor returns a copy of the store's network configuration, or nil when none is set.
func (b *InMemoryBackend) NetworkConfigurationFor(ctx context.Context, storeID string) *NetworkConfiguration {
	region := getRegion(ctx, b.region)

	b.mu.RLock("NetworkConfigurationFor")
	defer b.mu.RUnlock()

	cfg, ok := b.identityStores.Get(regionKey(region, storeID))
	if !ok {
		return nil
	}

	return cloneNetworkConfiguration(cfg.NetworkConfiguration)
}

// permits: no VPC endpoints exist here, so only an ApiAllowSourceIps entry admits a restricted store's caller.
func (n *NetworkConfiguration) permits(ip netip.Addr) bool {
	if n == nil {
		return true
	}

	vpceRequired := n.VpceAccessRequired != nil && *n.VpceAccessRequired
	if !vpceRequired && len(n.APIRestrictSourceVPCs) == 0 {
		return true
	}

	for _, entry := range n.APIAllowSourceIPs {
		if p, err := netip.ParsePrefix(entry); err == nil {
			if p.Contains(ip) {
				return true
			}

			continue
		}

		if a, err := netip.ParseAddr(entry); err == nil && a.Unmap() == ip {
			return true
		}
	}

	return false
}

func clientIP(remoteAddr string) (netip.Addr, bool) {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}

	ip, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}

	return ip.Unmap(), true
}
