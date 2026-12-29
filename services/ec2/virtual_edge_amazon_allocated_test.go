package ec2_test

import (
	"net/netip"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestVirtualEdgeAllowedAdvertisement_AmazonAllocated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		wantErr string
		in      ec2sdk.CreateVirtualEdgeNetworkGatewayAllowedAdvertisementInput
		bits    int
		v6      bool
	}{
		{name: "v4", in: ec2sdk.CreateVirtualEdgeNetworkGatewayAllowedAdvertisementInput{
			Ipv4NetmaskLength: aws.Int32(29)}, bits: 29},
		{name: "v6", in: ec2sdk.CreateVirtualEdgeNetworkGatewayAllowedAdvertisementInput{
			Ipv6NetmaskLength: aws.Int32(56)}, bits: 56, v6: true},
		{name: "v4_too_short", in: ec2sdk.CreateVirtualEdgeNetworkGatewayAllowedAdvertisementInput{
			Ipv4NetmaskLength: aws.Int32(24)}, wantErr: "InvalidParameterValue"},
		{name: "with_pool", in: ec2sdk.CreateVirtualEdgeNetworkGatewayAllowedAdvertisementInput{
			Ipv4NetmaskLength: aws.Int32(28), IpamPoolId: aws.String("ipam-pool-1")}, wantErr: "InvalidParameterValue"},
		{name: "global_type", in: ec2sdk.CreateVirtualEdgeNetworkGatewayAllowedAdvertisementInput{
			Ipv4NetmaskLength: aws.Int32(28),
			Types:             []types.VirtualEdgeNetworkGatewayAllowedAdvertisementType{"aws-global-network"},
		}, wantErr: "InvalidParameterValue"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newTestEC2Client(t, ec2.NewHandler(ec2.NewInMemoryBackend("000000000000", "us-east-1")))

			net, err := client.CreateSecondaryNetwork(t.Context(), &ec2sdk.CreateSecondaryNetworkInput{
				NetworkType:      types.SecondaryNetworkTypeVirtualEdge,
				VlanMode:         types.SecondaryNetworkVlanModeAccess,
				AvailabilityZone: aws.String("us-east-1a"),
			})
			require.NoError(t, err)

			gw, err := client.CreateVirtualEdgeNetworkGateway(t.Context(), &ec2sdk.CreateVirtualEdgeNetworkGatewayInput{
				SecondaryNetworkId: net.SecondaryNetwork.SecondaryNetworkId,
			})
			require.NoError(t, err)

			in := tt.in
			in.VirtualEdgeNetworkGatewayId = gw.VirtualEdgeNetworkGateway.VirtualEdgeNetworkGatewayId

			out, err := client.CreateVirtualEdgeNetworkGatewayAllowedAdvertisement(t.Context(), &in)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			adv := out.VirtualEdgeNetworkGatewayAllowedAdvertisement
			raw := aws.ToString(adv.Ipv4CidrBlock)
			if tt.v6 {
				raw = aws.ToString(adv.Ipv6CidrBlock)
			}

			p, perr := netip.ParsePrefix(raw)
			require.NoError(t, perr)
			assert.Equal(t, tt.bits, p.Bits())
			assert.Empty(t, aws.ToString(adv.IpamPoolId))
			assert.Equal(t, []types.VirtualEdgeNetworkGatewayAllowedAdvertisementType{"internet"}, adv.Types)

			again, err := client.CreateVirtualEdgeNetworkGatewayAllowedAdvertisement(t.Context(), &in)
			require.NoError(t, err)

			second := aws.ToString(again.VirtualEdgeNetworkGatewayAllowedAdvertisement.Ipv4CidrBlock)
			if tt.v6 {
				second = aws.ToString(again.VirtualEdgeNetworkGatewayAllowedAdvertisement.Ipv6CidrBlock)
			}

			assert.NotEqual(t, raw, second)
		})
	}
}
