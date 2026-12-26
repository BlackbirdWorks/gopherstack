package ec2_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestRestore_KeepsTagsOfLiveResources(t *testing.T) {
	t.Parallel()

	must := func(t require.TestingT, err error) { require.NoError(t, err) }

	tests := []struct {
		create func(t require.TestingT, b *ec2.InMemoryBackend) string
		name   string
	}{
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			v, err := b.CreateVpc("10.50.0.0/16", "")
			must(t, err)

			return v.ID
		}, "vpc"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			s, err := b.CreateSubnet("vpc-default", "172.31.200.0/24", "us-east-1a")
			must(t, err)

			return s.ID
		}, "subnet"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			g, err := b.CreateSecurityGroup("g", "d", "vpc-default")
			must(t, err)

			return g.ID
		}, "security group"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			g, err := b.CreateSecurityGroup("r", "d", "vpc-default")
			must(t, err)
			rules, err := b.DescribeSecurityGroupRules(g.ID)
			must(t, err)
			require.NotEmpty(t, rules)

			return rules[0].SecurityGroupRuleID
		}, "security group rule"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			i, err := b.RunInstances("ami-test", "t2.micro", "", 1)
			must(t, err)

			return i[0].ID
		}, "instance"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			v, err := b.CreateVolume("us-east-1a", "gp3", 8, "")
			must(t, err)

			return v.ID
		}, "volume"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			v, err := b.CreateVolume("us-east-1a", "gp3", 8, "")
			must(t, err)
			s, err := b.CreateSnapshot(v.ID, "d")
			must(t, err)

			return s.SnapshotID
		}, "snapshot"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			k, err := b.CreateKeyPair("kp", nil)
			must(t, err)

			return k.KeyPairID
		}, "key pair"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			e, err := b.CreateNetworkInterface("subnet-default", "d")
			must(t, err)

			return e.ID
		}, "network interface"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			g, err := b.CreateInternetGateway()
			must(t, err)

			return g.ID
		}, "internet gateway"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			a, err := b.AllocateAddress()
			must(t, err)
			n, err := b.CreateNatGateway("subnet-default", a.AllocationID, nil)
			must(t, err)

			return n.ID
		}, "nat gateway"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			r, err := b.CreateRouteTable("vpc-default")
			must(t, err)

			return r.ID
		}, "route table"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			n, err := b.CreateNetworkACL("vpc-default")
			must(t, err)

			return n.ID
		}, "network acl"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			l, err := b.CreateLaunchTemplate("lt", "ami-test", "t2.micro", nil)
			must(t, err)

			return l.ID
		}, "launch template"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			e, err := b.CreateVpcEndpoint("vpc-default", "com.amazonaws.us-east-1.s3", "Gateway", nil)
			must(t, err)

			return e.ID
		}, "vpc endpoint"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			g, err := b.CreateTransitGateway(ec2.CreateTransitGatewayParams{})
			must(t, err)

			return g.ID
		}, "transit gateway"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			a, err := b.AllocateAddress()
			must(t, err)

			return a.AllocationID
		}, "elastic ip"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			g, err := b.CreateEgressOnlyInternetGateway("vpc-default")
			must(t, err)

			return g.ID
		}, "egress only igw"},
		{func(t require.TestingT, b *ec2.InMemoryBackend) string {
			r, err := b.CreateSubnetCidrReservation("subnet-default", "172.31.0.0/28", "prefix", "d")
			must(t, err)

			return r.SubnetCIDRReservationID
		}, "subnet cidr reservation"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackend()
			id := tt.create(t, b)
			require.NoError(t, b.CreateTags([]string{id}, map[string]string{"k": "v"}))

			b2 := newTestBackend()
			require.NoError(t, b2.Restore(t.Context(), b.Snapshot(t.Context())))

			assert.Equal(t, map[string]string{"k": "v"}, b2.TagsForResource(id))
		})
	}
}
