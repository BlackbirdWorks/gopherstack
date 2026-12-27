package ec2net

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
)

const otherRegion = "eu-west-1"

func TestResolversFindOtherRegionResources(t *testing.T) {
	t.Parallel()

	svc, err := (&ec2backend.Provider{}).Init(&service.AppContext{
		Config:     testConfig{cfg: config.NewGlobalConfig("000000000000", "us-east-1", 0, 0, false, 0)},
		JanitorCtx: t.Context(),
	})
	require.NoError(t, err)

	ec2H, ok := svc.(*ec2backend.Handler)
	require.True(t, ok)

	euEC2, ok := ec2H.BackendFor(otherRegion).(*ec2backend.InMemoryBackend)
	require.True(t, ok)

	vpc, err := euEC2.CreateVpc("10.20.0.0/16", "")
	require.NoError(t, err)

	subnet, err := euEC2.CreateSubnet(vpc.ID, "10.20.1.0/24", otherRegion+"b")
	require.NoError(t, err)

	vgw, err := euEC2.CreateVpnGateway("ipsec.1", 0)
	require.NoError(t, err)

	regions := NewRegions(ec2H)
	subnetArn := "arn:aws:ec2:" + otherRegion + ":000000000000:subnet/" + subnet.ID

	tests := []struct {
		check func() bool
		name  string
		want  bool
	}{
		{
			name:  "elb-subnet",
			check: func() bool { return (&elbEC2ResolverAdapter{regions: regions}).SubnetExists(subnet.ID) },
			want:  true,
		},
		{
			name:  "elb-unknown",
			check: func() bool { return (&elbEC2ResolverAdapter{regions: regions}).SubnetExists("subnet-none") },
		},
		{
			name:  "efs-az",
			check: func() bool { return (&efsEC2ResolverAdapter{regions: regions}).SubnetAZ(subnet.ID) == otherRegion+"b" },
			want:  true,
		},
		{
			name: "directconnect-vgw",
			check: func() bool {
				return (&directConnectEC2ResolverAdapter{regions: regions}).ResolveVpnGateway(vgw.VpnGatewayID)
			},
			want: true,
		},
		{
			name:  "networkmanager-arn-region",
			check: func() bool { return (&networkManagerEC2ResolverAdapter{regions: regions}).ResolveSubnet(subnetArn) },
			want:  true,
		},
		{
			name: "networkmanager-wrong-region",
			check: func() bool {
				return (&networkManagerEC2ResolverAdapter{regions: regions}).
					ResolveSubnet("arn:aws:ec2:us-east-1:000000000000:subnet/" + subnet.ID)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, tc.check())
		})
	}
}
