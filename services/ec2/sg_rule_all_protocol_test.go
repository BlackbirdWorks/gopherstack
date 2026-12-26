package ec2_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSecurityGroupRule_AllProtocolPorts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		protocol string
		from, to int32
		wantFrom int32
		wantTo   int32
	}{
		{"all ports unset", "-1", 0, 0, -1, -1},
		{"tcp range", "tcp", 80, 90, 80, 90},
		{"icmp all types", "icmp", -1, -1, -1, -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)

			perm := types.IpPermission{
				IpProtocol: aws.String(tt.protocol),
				IpRanges:   []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
			}
			if tt.protocol != "-1" {
				perm.FromPort, perm.ToPort = aws.Int32(tt.from), aws.Int32(tt.to)
			}

			out, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
				GroupId: aws.String(gid), IpPermissions: []types.IpPermission{perm},
			})
			require.NoError(t, err)
			require.Len(t, out.SecurityGroupRules, 1)

			got, found := describeRuleByID(t, c, aws.ToString(out.SecurityGroupRules[0].SecurityGroupRuleId))
			require.True(t, found)
			assert.Equal(t, tt.wantFrom, aws.ToInt32(got.FromPort))
			assert.Equal(t, tt.wantTo, aws.ToInt32(got.ToPort))
			assert.Equal(t, tt.wantFrom, aws.ToInt32(out.SecurityGroupRules[0].FromPort))
		})
	}
}

func TestSecurityGroupRule_AllProtocolIgnoresPorts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		protocol string
		from, to int32
	}{
		{"single port", "-1", 22, 22},
		{"port above icmp max", "-1", 443, 443},
		{"range", "-1", 80, 90},
		{"reversed range", "-1", 90, 80},
		{"out of range", "-1", 0, 70000},
		{"all keyword", "all", 22, 22},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)
			perm := func(from, to int32) types.IpPermission {
				return types.IpPermission{
					IpProtocol: aws.String(tt.protocol),
					FromPort:   aws.Int32(from), ToPort: aws.Int32(to),
					IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
				}
			}

			out, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
				GroupId: aws.String(gid), IpPermissions: []types.IpPermission{perm(tt.from, tt.to)},
			})
			require.NoError(t, err)
			require.Len(t, out.SecurityGroupRules, 1)

			got, found := describeRuleByID(t, c, aws.ToString(out.SecurityGroupRules[0].SecurityGroupRuleId))
			require.True(t, found)
			assert.Equal(t, int32(-1), aws.ToInt32(got.FromPort))
			assert.Equal(t, int32(-1), aws.ToInt32(got.ToPort))

			_, err = c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
				GroupId: aws.String(gid), IpPermissions: []types.IpPermission{perm(0, 0)},
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "InvalidPermission.Duplicate")

			sgs, err := c.DescribeSecurityGroups(
				t.Context(), &ec2sdk.DescribeSecurityGroupsInput{GroupIds: []string{gid}},
			)
			require.NoError(t, err)
			require.Len(t, sgs.SecurityGroups[0].IpPermissions, 1)
			assert.Nil(t, sgs.SecurityGroups[0].IpPermissions[0].FromPort)
		})
	}
}

func TestModifySecurityGroupRules_AllProtocolIgnoresPorts(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)

	out, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
		GroupId: aws.String(gid),
		IpPermissions: []types.IpPermission{{
			IpProtocol: aws.String("tcp"), FromPort: aws.Int32(22), ToPort: aws.Int32(22),
			IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
		}},
	})
	require.NoError(t, err)

	id := aws.ToString(out.SecurityGroupRules[0].SecurityGroupRuleId)

	_, err = c.ModifySecurityGroupRules(t.Context(), &ec2sdk.ModifySecurityGroupRulesInput{
		GroupId: aws.String(gid),
		SecurityGroupRules: []types.SecurityGroupRuleUpdate{{
			SecurityGroupRuleId: aws.String(id),
			SecurityGroupRule: &types.SecurityGroupRuleRequest{
				IpProtocol: aws.String("-1"), FromPort: aws.Int32(443), ToPort: aws.Int32(443),
				CidrIpv4: aws.String("10.0.0.0/8"),
			},
		}},
	})
	require.NoError(t, err)

	got, found := describeRuleByID(t, c, id)
	require.True(t, found)
	assert.Equal(t, int32(-1), aws.ToInt32(got.FromPort))
	assert.Equal(t, int32(-1), aws.ToInt32(got.ToPort))
}
