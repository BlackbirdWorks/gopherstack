package ec2_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ruleIDsByDirection(t *testing.T, c *ec2sdk.Client, gid string, egress bool) map[string]bool {
	t.Helper()

	out, err := c.DescribeSecurityGroupRules(t.Context(), &ec2sdk.DescribeSecurityGroupRulesInput{
		Filters: []types.Filter{{Name: aws.String("group-id"), Values: []string{gid}}},
	})
	require.NoError(t, err)

	ids := map[string]bool{}

	for _, r := range out.SecurityGroupRules {
		if aws.ToBool(r.IsEgress) == egress {
			ids[aws.ToString(r.SecurityGroupRuleId)] = true
		}
	}

	return ids
}

func TestSecurityGroupRuleTags_ValidatedBeforeCreate(t *testing.T) {
	t.Parallel()

	long := make([]byte, 300)
	for i := range long {
		long[i] = 'x'
	}

	tests := []struct {
		name   string
		key    string
		value  string
		egress bool
	}{
		{name: "reserved ingress", key: "aws:owned", value: "v"},
		{name: "reserved egress", egress: true, key: "AWS:owned", value: "v"},
		{name: "long value ingress", key: "k", value: string(long)},
		{name: "long value egress", egress: true, key: "k", value: string(long)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)
			before := ruleIDsByDirection(t, c, gid, tt.egress)

			perms := []types.IpPermission{{
				IpProtocol: aws.String("tcp"), FromPort: aws.Int32(80), ToPort: aws.Int32(80),
				IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
			}}
			specs := ruleTagSpec(tt.key, tt.value)

			var err error
			if tt.egress {
				_, err = c.AuthorizeSecurityGroupEgress(t.Context(), &ec2sdk.AuthorizeSecurityGroupEgressInput{
					GroupId: aws.String(gid), IpPermissions: perms, TagSpecifications: specs,
				})
			} else {
				_, err = c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
					GroupId: aws.String(gid), IpPermissions: perms, TagSpecifications: specs,
				})
			}

			require.Error(t, err)
			assert.Equal(t, "InvalidParameterValue", apiCode(t, err))
			assert.Equal(t, before, ruleIDsByDirection(t, c, gid, tt.egress))
		})
	}
}

func TestSecurityGroupRuleTags_RevokeByPermissionDropsEveryMatch(t *testing.T) {
	t.Parallel()

	for _, egress := range []bool{false, true} {
		name := "ingress"
		if egress {
			name = "egress"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			c, b, gid := newSGRuleEnv(t)
			ruleA := aws.ToString(authorizeTaggedRule(t, c, gid, egress, 80, ruleTagSpec("n", "a")).SecurityGroupRuleId)
			ruleB := aws.ToString(
				authorizeTaggedRule(t, c, gid, egress, 443, ruleTagSpec("n", "b")).SecurityGroupRuleId,
			)

			_, err := c.ModifySecurityGroupRules(t.Context(), &ec2sdk.ModifySecurityGroupRulesInput{
				GroupId: aws.String(gid),
				SecurityGroupRules: []types.SecurityGroupRuleUpdate{{
					SecurityGroupRuleId: aws.String(ruleB),
					SecurityGroupRule: &types.SecurityGroupRuleRequest{
						IpProtocol: aws.String("tcp"), FromPort: aws.Int32(80), ToPort: aws.Int32(80),
						CidrIpv4: aws.String("10.0.0.0/8"),
					},
				}},
			})
			require.NoError(t, err)

			perms := []types.IpPermission{{
				IpProtocol: aws.String("tcp"), FromPort: aws.Int32(80), ToPort: aws.Int32(80),
				IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
			}}

			if egress {
				_, err = c.RevokeSecurityGroupEgress(t.Context(), &ec2sdk.RevokeSecurityGroupEgressInput{
					GroupId: aws.String(gid), IpPermissions: perms,
				})
			} else {
				_, err = c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
					GroupId: aws.String(gid), IpPermissions: perms,
				})
			}

			require.NoError(t, err)

			remaining := ruleIDsByDirection(t, c, gid, egress)
			assert.False(t, remaining[ruleA])
			assert.False(t, remaining[ruleB])
			assert.Empty(t, b.TagsForResource(ruleA))
			assert.Empty(t, b.TagsForResource(ruleB))
		})
	}
}

func TestSecurityGroupRule_AllProtocolPortsMatchInEveryForm(t *testing.T) {
	t.Parallel()

	tests := []struct {
		from, to *int32
		name     string
	}{
		{name: "reported", from: aws.Int32(-1), to: aws.Int32(-1)},
		{name: "zero", from: aws.Int32(0), to: aws.Int32(0)},
		{name: "omitted"},
	}

	for _, egress := range []bool{false, true} {
		dir := "ingress"
		if egress {
			dir = "egress"
		}

		for _, tt := range tests {
			t.Run(dir+" "+tt.name, func(t *testing.T) {
				t.Parallel()

				c, _, gid := newSGRuleEnv(t)
				perm := func(from, to *int32) []types.IpPermission {
					return []types.IpPermission{{
						IpProtocol: aws.String("-1"), FromPort: from, ToPort: to,
						IpRanges: []types.IpRange{{CidrIp: aws.String("10.1.0.0/16")}},
					}}
				}

				var id string

				if egress {
					out, err := c.AuthorizeSecurityGroupEgress(t.Context(), &ec2sdk.AuthorizeSecurityGroupEgressInput{
						GroupId: aws.String(gid), IpPermissions: perm(nil, nil),
					})
					require.NoError(t, err)

					id = aws.ToString(out.SecurityGroupRules[0].SecurityGroupRuleId)
				} else {
					out, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
						GroupId: aws.String(gid), IpPermissions: perm(nil, nil),
					})
					require.NoError(t, err)

					id = aws.ToString(out.SecurityGroupRules[0].SecurityGroupRuleId)
				}

				got, found := describeRuleByID(t, c, id)
				require.True(t, found)
				assert.Equal(t, int32(-1), aws.ToInt32(got.FromPort))

				var err error
				if egress {
					_, err = c.AuthorizeSecurityGroupEgress(t.Context(), &ec2sdk.AuthorizeSecurityGroupEgressInput{
						GroupId: aws.String(gid), IpPermissions: perm(tt.from, tt.to),
					})
				} else {
					_, err = c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
						GroupId: aws.String(gid), IpPermissions: perm(tt.from, tt.to),
					})
				}

				require.Error(t, err)
				assert.Equal(t, "InvalidPermission.Duplicate", apiCode(t, err))

				if egress {
					_, err = c.RevokeSecurityGroupEgress(t.Context(), &ec2sdk.RevokeSecurityGroupEgressInput{
						GroupId: aws.String(gid), IpPermissions: perm(tt.from, tt.to),
					})
				} else {
					_, err = c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
						GroupId: aws.String(gid), IpPermissions: perm(tt.from, tt.to),
					})
				}

				require.NoError(t, err)

				_, found = describeRuleByID(t, c, id)
				assert.False(t, found)
			})
		}
	}
}
