package ec2

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAmazonAllocationSkipsAnOccupiedPool(t *testing.T) {
	t.Parallel()

	_, b := newFollowHandler()
	net, err := b.CreateSecondaryNetworkFromSpec(SecondaryNetworkSpec{
		NetworkType: secondaryNetworkTypeVirtualEdge, VlanMode: secondaryVlanModeAccess, AvailabilityZone: "us-east-1a",
	})
	require.NoError(t, err)

	gw, err := b.CreateVirtualEdgeNetworkGateway(net.SecondaryNetworkID, "", nil)
	require.NoError(t, err)

	ipam, err := b.CreateIpam()
	require.NoError(t, err)

	pool, err := b.CreateIpamPool(ipam.IpamID, "ipv6", "us-east-1", "")
	require.NoError(t, err)
	_, err = b.ProvisionIpamPoolCidr(pool.IpamPoolID, vengAllocPoolV6)
	require.NoError(t, err)

	_, err = b.CreateVirtualEdgeNetworkGatewayAllowedAdvertisement(VirtualEdgeAllowedAdvertisementSpec{
		GatewayID:     gw.ID,
		IpamPoolID:    pool.IpamPoolID,
		Ipv6CidrBlock: vengAllocPoolV6,
		Types:         []string{vengScopeInternet},
	})
	require.NoError(t, err)

	_, err = b.CreateVirtualEdgeNetworkGatewayAllowedAdvertisement(VirtualEdgeAllowedAdvertisementSpec{
		GatewayID: gw.ID, Ipv6NetmaskLength: 64,
	})
	require.ErrorIs(t, err, ErrInvalidParameter)
}
