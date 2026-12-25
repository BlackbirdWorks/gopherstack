package ec2_test

import (
	"fmt"
	"sort"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ruleViews(t *testing.T, c *ec2sdk.Client, gid string) ([]string, []string) {
	t.Helper()

	rules, err := c.DescribeSecurityGroupRules(t.Context(), &ec2sdk.DescribeSecurityGroupRulesInput{
		Filters: []types.Filter{{Name: aws.String("group-id"), Values: []string{gid}}},
	})
	require.NoError(t, err)

	var fromRules []string

	for _, r := range rules.SecurityGroupRules {
		if aws.ToBool(r.IsEgress) {
			continue
		}

		fromRules = append(fromRules, fmt.Sprintf("%d-%d %s %s",
			aws.ToInt32(r.FromPort), aws.ToInt32(r.ToPort), aws.ToString(r.CidrIpv4), aws.ToString(r.Description)))
	}

	groups, err := c.DescribeSecurityGroups(t.Context(), &ec2sdk.DescribeSecurityGroupsInput{GroupIds: []string{gid}})
	require.NoError(t, err)
	require.Len(t, groups.SecurityGroups, 1)

	var fromPerms []string

	for _, p := range groups.SecurityGroups[0].IpPermissions {
		for _, r := range p.IpRanges {
			fromPerms = append(fromPerms, fmt.Sprintf("%d-%d %s %s",
				aws.ToInt32(p.FromPort), aws.ToInt32(p.ToPort), aws.ToString(r.CidrIp), aws.ToString(r.Description)))
		}
	}

	sort.Strings(fromRules)
	sort.Strings(fromPerms)

	return fromRules, fromPerms
}

func TestSecurityGroupRule_ViewsAgreeAfterMutations(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)
	first := authorizeTaggedRule(t, c, gid, false, 1000, nil)
	second := authorizeTaggedRule(t, c, gid, false, 2000, nil)

	steps := []struct {
		name string
		do   func(t *testing.T)
		want []string
	}{
		{"authorized", func(*testing.T) {}, []string{"1000-1000 10.0.0.0/8 ", "2000-2000 10.0.0.0/8 "}},
		{"modify", func(t *testing.T) {
			t.Helper()

			_, err := c.ModifySecurityGroupRules(t.Context(), &ec2sdk.ModifySecurityGroupRulesInput{
				GroupId: aws.String(gid),
				SecurityGroupRules: []types.SecurityGroupRuleUpdate{{
					SecurityGroupRuleId: first.SecurityGroupRuleId,
					SecurityGroupRule: &types.SecurityGroupRuleRequest{
						IpProtocol: aws.String("tcp"), FromPort: aws.Int32(1001), ToPort: aws.Int32(1002),
						CidrIpv4: aws.String("172.16.0.0/12"), Description: aws.String("moved"),
					},
				}},
			})
			require.NoError(t, err)
		}, []string{"1001-1002 172.16.0.0/12 moved", "2000-2000 10.0.0.0/8 "}},
		{"describe update", func(t *testing.T) {
			t.Helper()

			in := &ec2sdk.UpdateSecurityGroupRuleDescriptionsIngressInput{
				GroupId: aws.String(gid),
				IpPermissions: []types.IpPermission{{
					IpProtocol: aws.String("tcp"), FromPort: aws.Int32(2000), ToPort: aws.Int32(2000),
					IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8"), Description: aws.String("second")}},
				}},
			}
			_, err := c.UpdateSecurityGroupRuleDescriptionsIngress(t.Context(), in)
			require.NoError(t, err)
		}, []string{"1001-1002 172.16.0.0/12 moved", "2000-2000 10.0.0.0/8 second"}},
		{"revoke", func(t *testing.T) {
			t.Helper()

			_, err := c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
				GroupId: aws.String(gid), SecurityGroupRuleIds: []string{aws.ToString(first.SecurityGroupRuleId)},
			})
			require.NoError(t, err)
		}, []string{"2000-2000 10.0.0.0/8 second"}},
	}

	for _, s := range steps {
		s.do(t)

		fromRules, fromPerms := ruleViews(t, c, gid)
		assert.Equal(t, s.want, fromRules, s.name)
		assert.Equal(t, s.want, fromPerms, s.name)
	}

	got, found := describeRuleByID(t, c, aws.ToString(second.SecurityGroupRuleId))
	require.True(t, found)
	assert.Equal(t, "second", aws.ToString(got.Description))
}
