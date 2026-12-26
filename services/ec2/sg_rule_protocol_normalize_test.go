package ec2_test

import (
	"bytes"
	"net"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/sgfilter"
	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestSecurityGroupRule_ProtocolAliasEnforced(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		protocol string
		flow     string
		port     int
		want     bool
	}{
		{"all keyword tcp", "all", "tcp", 8080, true},
		{"all keyword udp", "all", "udp", 53, true},
		{"empty protocol", "", "tcp", 8080, true},
		{"minus one", "-1", "tcp", 8080, true},
		{"numeric tcp in range", "6", "tcp", 443, true},
		{"numeric tcp out of range", "6", "tcp", 80, false},
		{"numeric udp in range", "17", "udp", 443, true},
		{"numeric udp wrong proto", "17", "tcp", 443, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := ec2.NewInMemoryBackend("123456789012", "us-east-1")
			sg, err := b.CreateSecurityGroup("alias", "alias", "vpc-default")
			require.NoError(t, err)

			enf := sgfilter.New()
			enf.SetSource(ec2.NewHandler(b).SecurityGroupSource())

			require.NoError(t, b.AuthorizeSecurityGroupIngress(sg.ID, []ec2.SecurityGroupRule{
				{Protocol: tt.protocol, IPRange: "127.0.0.1/32", FromPort: 443, ToPort: 443},
			}))

			loop := &net.TCPAddr{IP: net.ParseIP("127.0.0.1")}
			assert.Equal(t, tt.want, enf.AdmitIngress([]string{sg.ID}, tt.flow, tt.port, loop))
		})
	}
}

func TestSecurityGroupRule_ProtocolAliasStoredCanonical(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		protocol  string
		wantProto string
	}{
		{"all", "all", "-1"},
		{"numeric tcp", "6", "tcp"},
		{"numeric udp", "17", "udp"},
		{"numeric icmp", "1", "icmp"},
		{"numeric icmpv6", "58", "icmpv6"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)

			perm := types.IpPermission{
				IpProtocol: aws.String(tt.protocol),
				IpRanges:   []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
			}
			switch tt.wantProto {
			case "tcp", "udp":
				perm.FromPort, perm.ToPort = aws.Int32(443), aws.Int32(443)
			case "icmp", "icmpv6":
				perm.FromPort, perm.ToPort = aws.Int32(-1), aws.Int32(-1)
			}

			if tt.protocol == "all" {
				perm.FromPort, perm.ToPort = aws.Int32(443), aws.Int32(443)
			}

			out, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
				GroupId: aws.String(gid), IpPermissions: []types.IpPermission{perm},
			})
			require.NoError(t, err)
			require.Len(t, out.SecurityGroupRules, 1)
			assert.Equal(t, tt.wantProto, aws.ToString(out.SecurityGroupRules[0].IpProtocol))

			rule, found := describeRuleByID(t, c, aws.ToString(out.SecurityGroupRules[0].SecurityGroupRuleId))
			require.True(t, found)
			assert.Equal(t, tt.wantProto, aws.ToString(rule.IpProtocol))

			groups, err := c.DescribeSecurityGroups(t.Context(), &ec2sdk.DescribeSecurityGroupsInput{
				GroupIds: []string{gid},
			})
			require.NoError(t, err)
			require.Len(t, groups.SecurityGroups, 1)
			require.Len(t, groups.SecurityGroups[0].IpPermissions, 1)
			assert.Equal(t, tt.wantProto, aws.ToString(groups.SecurityGroups[0].IpPermissions[0].IpProtocol))
		})
	}
}

func TestSecurityGroupRule_RevokeAcrossProtocolAliases(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		authorize string
		revoke    string
		ports     bool
	}{
		{"revoke all removes minus one", "-1", "all", false},
		{"revoke minus one removes all", "all", "-1", false},
		{"revoke numeric removes tcp", "tcp", "6", true},
		{"revoke tcp removes numeric", "6", "tcp", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)

			perm := func(proto string) types.IpPermission {
				p := types.IpPermission{
					IpProtocol: aws.String(proto),
					IpRanges:   []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
				}
				if tt.ports {
					p.FromPort, p.ToPort = aws.Int32(443), aws.Int32(443)
				}

				return p
			}

			_, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
				GroupId: aws.String(gid), IpPermissions: []types.IpPermission{perm(tt.authorize)},
			})
			require.NoError(t, err)

			out, err := c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
				GroupId: aws.String(gid), IpPermissions: []types.IpPermission{perm(tt.revoke)},
			})
			require.NoError(t, err)
			assert.Empty(t, out.UnknownIpPermissions)
			assert.Len(t, out.RevokedSecurityGroupRules, 1)

			groups, err := c.DescribeSecurityGroups(t.Context(), &ec2sdk.DescribeSecurityGroupsInput{
				GroupIds: []string{gid},
			})
			require.NoError(t, err)
			assert.Empty(t, groups.SecurityGroups[0].IpPermissions)
		})
	}
}

func TestSecurityGroupRule_RestoreNormalizesStoredProtocol(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		stored    string
		wantProto string
	}{
		{"all", "all", "-1"},
		{"numeric tcp", "6", "tcp"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := ec2.NewInMemoryBackend("123456789012", "us-east-1")
			sg, err := src.CreateSecurityGroup("legacy", "legacy", "vpc-default")
			require.NoError(t, err)
			require.NoError(t, src.AuthorizeSecurityGroupIngress(sg.ID, []ec2.SecurityGroupRule{
				{Protocol: "tcp", IPRange: "127.0.0.1/32", FromPort: 443, ToPort: 443},
			}))

			snap := src.Snapshot(t.Context())
			require.True(t, bytes.Contains(snap, []byte(`"protocol":"tcp"`)))
			snap = bytes.Replace(snap, []byte(`"protocol":"tcp"`), []byte(`"protocol":"`+tt.stored+`"`), 1)

			dst := ec2.NewInMemoryBackend("123456789012", "us-east-1")
			require.NoError(t, dst.Restore(t.Context(), snap))

			got := dst.DescribeSecurityGroups([]string{sg.ID})
			require.Len(t, got, 1)
			require.Len(t, got[0].IngressRules, 1)
			assert.Equal(t, tt.wantProto, got[0].IngressRules[0].Protocol)

			enf := sgfilter.New()
			enf.SetSource(ec2.NewHandler(dst).SecurityGroupSource())

			loop := &net.TCPAddr{IP: net.ParseIP("127.0.0.1")}
			assert.True(t, enf.AdmitIngress([]string{sg.ID}, "tcp", 443, loop))
		})
	}
}
