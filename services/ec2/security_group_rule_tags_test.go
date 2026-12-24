package ec2_test

import (
	"regexp"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func newSGRuleEnv(t *testing.T) (*ec2sdk.Client, *ec2.InMemoryBackend, string) {
	t.Helper()

	b := ec2.NewInMemoryBackend("000000000000", "us-east-1")
	h := ec2.NewHandler(b)
	h.AccountID = "000000000000"
	h.Region = "us-east-1"
	c := newTestEC2Client(t, h)

	sg, err := c.CreateSecurityGroup(t.Context(), &ec2sdk.CreateSecurityGroupInput{
		GroupName: aws.String("rule-tags"), Description: aws.String("rule tags"),
	})
	require.NoError(t, err)

	return c, b, aws.ToString(sg.GroupId)
}

func ruleTagSpec(kv ...string) []types.TagSpecification {
	var tags []types.Tag
	for i := 0; i+1 < len(kv); i += 2 {
		tags = append(tags, types.Tag{Key: aws.String(kv[i]), Value: aws.String(kv[i+1])})
	}

	return []types.TagSpecification{{ResourceType: types.ResourceTypeSecurityGroupRule, Tags: tags}}
}

func tagsToMap(tags []types.Tag) map[string]string {
	m := make(map[string]string, len(tags))
	for _, tg := range tags {
		m[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
	}

	return m
}

func describeRuleByID(t *testing.T, c *ec2sdk.Client, id string) (types.SecurityGroupRule, bool) {
	t.Helper()

	out, err := c.DescribeSecurityGroupRules(t.Context(), &ec2sdk.DescribeSecurityGroupRulesInput{
		SecurityGroupRuleIds: []string{id},
	})
	require.NoError(t, err)

	if len(out.SecurityGroupRules) == 0 {
		return types.SecurityGroupRule{}, false
	}

	return out.SecurityGroupRules[0], true
}

func authorizeTaggedRule(
	t *testing.T, c *ec2sdk.Client, gid string, egress bool, port int32, specs []types.TagSpecification,
) types.SecurityGroupRule {
	t.Helper()

	perms := []types.IpPermission{{
		IpProtocol: aws.String("tcp"), FromPort: aws.Int32(port), ToPort: aws.Int32(port),
		IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
	}}

	var rules []types.SecurityGroupRule

	if egress {
		out, err := c.AuthorizeSecurityGroupEgress(t.Context(), &ec2sdk.AuthorizeSecurityGroupEgressInput{
			GroupId: aws.String(gid), IpPermissions: perms, TagSpecifications: specs,
		})
		require.NoError(t, err)

		rules = out.SecurityGroupRules
	} else {
		out, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
			GroupId: aws.String(gid), IpPermissions: perms, TagSpecifications: specs,
		})
		require.NoError(t, err)

		rules = out.SecurityGroupRules
	}

	require.Len(t, rules, 1)

	return rules[0]
}

func TestSecurityGroupRuleTags_Lifecycle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		egress bool
	}{
		{name: "ingress", egress: false},
		{name: "egress", egress: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)
			rule := authorizeTaggedRule(t, c, gid, tt.egress, 8080, ruleTagSpec("Name", "web", "Env", "prod"))
			id := aws.ToString(rule.SecurityGroupRuleId)

			assert.Equal(t, map[string]string{"Name": "web", "Env": "prod"}, tagsToMap(rule.Tags))

			got, found := describeRuleByID(t, c, id)
			require.True(t, found)
			assert.Equal(t, map[string]string{"Name": "web", "Env": "prod"}, tagsToMap(got.Tags))

			_, err := c.CreateTags(t.Context(), &ec2sdk.CreateTagsInput{
				Resources: []string{id}, Tags: []types.Tag{{Key: aws.String("Extra"), Value: aws.String("1")}},
			})
			require.NoError(t, err)

			got, _ = describeRuleByID(t, c, id)
			assert.Equal(t, map[string]string{"Name": "web", "Env": "prod", "Extra": "1"}, tagsToMap(got.Tags))

			dt, err := c.DescribeTags(t.Context(), &ec2sdk.DescribeTagsInput{
				Filters: []types.Filter{{Name: aws.String("resource-id"), Values: []string{id}}},
			})
			require.NoError(t, err)
			require.Len(t, dt.Tags, 3)

			for _, tg := range dt.Tags {
				assert.Equal(t, types.ResourceTypeSecurityGroupRule, tg.ResourceType)
			}

			_, err = c.DeleteTags(t.Context(), &ec2sdk.DeleteTagsInput{
				Resources: []string{id}, Tags: []types.Tag{{Key: aws.String("Extra")}},
			})
			require.NoError(t, err)

			got, _ = describeRuleByID(t, c, id)
			assert.Equal(t, map[string]string{"Name": "web", "Env": "prod"}, tagsToMap(got.Tags))
		})
	}
}

func TestSecurityGroupRuleTags_DescribeFilters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		filter types.Filter
		want   int
	}{
		{name: "tag_key_value", filter: types.Filter{Name: aws.String("tag:Env"), Values: []string{"prod"}}, want: 1},
		{name: "tag_value_miss", filter: types.Filter{Name: aws.String("tag:Env"), Values: []string{"dev"}}, want: 0},
		{name: "tag_key", filter: types.Filter{Name: aws.String("tag-key"), Values: []string{"Env"}}, want: 1},
		{name: "tag_key_miss", filter: types.Filter{Name: aws.String("tag-key"), Values: []string{"Nope"}}, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)
			authorizeTaggedRule(t, c, gid, false, 80, ruleTagSpec("Env", "prod"))
			authorizeTaggedRule(t, c, gid, false, 81, nil)

			out, err := c.DescribeSecurityGroupRules(t.Context(), &ec2sdk.DescribeSecurityGroupRulesInput{
				Filters: []types.Filter{{Name: aws.String("group-id"), Values: []string{gid}}, tt.filter},
			})
			require.NoError(t, err)
			assert.Len(t, out.SecurityGroupRules, tt.want)
		})
	}
}

func TestSecurityGroupRuleTags_UnknownRule(t *testing.T) {
	t.Parallel()

	c, _, _ := newSGRuleEnv(t)

	_, err := c.CreateTags(t.Context(), &ec2sdk.CreateTagsInput{
		Resources: []string{"sgr-0123456789abcdef0"},
		Tags:      []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	})
	require.Error(t, err)
	assert.Equal(t, "InvalidSecurityGroupRuleId.NotFound", apiCode(t, err))
}

func TestSecurityGroupRuleTags_DefaultEgressRule(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)

	out, err := c.DescribeSecurityGroupRules(t.Context(), &ec2sdk.DescribeSecurityGroupRulesInput{
		Filters: []types.Filter{{Name: aws.String("group-id"), Values: []string{gid}}},
	})
	require.NoError(t, err)
	require.Len(t, out.SecurityGroupRules, 1)

	id := aws.ToString(out.SecurityGroupRules[0].SecurityGroupRuleId)

	_, err = c.CreateTags(t.Context(), &ec2sdk.CreateTagsInput{
		Resources: []string{id}, Tags: []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	})
	require.NoError(t, err)

	got, _ := describeRuleByID(t, c, id)
	assert.Equal(t, map[string]string{"k": "v"}, tagsToMap(got.Tags))
}

func TestSecurityGroupRuleTags_Cleanup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		revoke func(t *testing.T, c *ec2sdk.Client, gid string, rule types.SecurityGroupRule)
		name   string
		egress bool
	}{
		{
			name: "revoke_ingress_by_id",
			revoke: func(t *testing.T, c *ec2sdk.Client, gid string, rule types.SecurityGroupRule) {
				t.Helper()

				_, err := c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
					GroupId: aws.String(gid), SecurityGroupRuleIds: []string{aws.ToString(rule.SecurityGroupRuleId)},
				})
				require.NoError(t, err)
			},
		},
		{
			name:   "revoke_egress_by_id",
			egress: true,
			revoke: func(t *testing.T, c *ec2sdk.Client, gid string, rule types.SecurityGroupRule) {
				t.Helper()

				_, err := c.RevokeSecurityGroupEgress(t.Context(), &ec2sdk.RevokeSecurityGroupEgressInput{
					GroupId: aws.String(gid), SecurityGroupRuleIds: []string{aws.ToString(rule.SecurityGroupRuleId)},
				})
				require.NoError(t, err)
			},
		},
		{
			name: "revoke_ingress_by_permission",
			revoke: func(t *testing.T, c *ec2sdk.Client, gid string, _ types.SecurityGroupRule) {
				t.Helper()

				_, err := c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
					GroupId: aws.String(gid),
					IpPermissions: []types.IpPermission{{
						IpProtocol: aws.String("tcp"), FromPort: aws.Int32(9000), ToPort: aws.Int32(9000),
						IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
					}},
				})
				require.NoError(t, err)
			},
		},
		{
			name:   "revoke_egress_by_permission",
			egress: true,
			revoke: func(t *testing.T, c *ec2sdk.Client, gid string, _ types.SecurityGroupRule) {
				t.Helper()

				_, err := c.RevokeSecurityGroupEgress(t.Context(), &ec2sdk.RevokeSecurityGroupEgressInput{
					GroupId: aws.String(gid),
					IpPermissions: []types.IpPermission{{
						IpProtocol: aws.String("tcp"), FromPort: aws.Int32(9000), ToPort: aws.Int32(9000),
						IpRanges: []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
					}},
				})
				require.NoError(t, err)
			},
		},
		{
			name: "delete_group",
			revoke: func(t *testing.T, c *ec2sdk.Client, gid string, _ types.SecurityGroupRule) {
				t.Helper()

				_, err := c.DeleteSecurityGroup(t.Context(), &ec2sdk.DeleteSecurityGroupInput{GroupId: aws.String(gid)})
				require.NoError(t, err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, b, gid := newSGRuleEnv(t)
			rule := authorizeTaggedRule(t, c, gid, tt.egress, 9000, ruleTagSpec("k", "v"))
			id := aws.ToString(rule.SecurityGroupRuleId)

			require.NotEmpty(t, b.TagsForResource(id))

			tt.revoke(t, c, gid, rule)

			_, found := describeRuleByID(t, c, id)
			assert.False(t, found)
			assert.Empty(t, b.TagsForResource(id))
			assert.Empty(t, b.DescribeTags([]string{id}))
		})
	}
}

func TestSecurityGroupRuleTags_RevokeUnknownID(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)

	_, err := c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
		GroupId: aws.String(gid), SecurityGroupRuleIds: []string{"sgr-0123456789abcdef0"},
	})
	require.Error(t, err)
	assert.Equal(t, "InvalidSecurityGroupRuleId.NotFound", apiCode(t, err))
}

func TestSecurityGroupRuleTags_ModifyKeepsTagsAndID(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)
	rule := authorizeTaggedRule(t, c, gid, false, 8080, ruleTagSpec("k", "v"))
	id := aws.ToString(rule.SecurityGroupRuleId)

	_, err := c.ModifySecurityGroupRules(t.Context(), &ec2sdk.ModifySecurityGroupRulesInput{
		GroupId: aws.String(gid),
		SecurityGroupRules: []types.SecurityGroupRuleUpdate{{
			SecurityGroupRuleId: aws.String(id),
			SecurityGroupRule: &types.SecurityGroupRuleRequest{
				IpProtocol: aws.String("tcp"), FromPort: aws.Int32(8081), ToPort: aws.Int32(8081),
				CidrIpv4: aws.String("10.0.0.0/8"),
			},
		}},
	})
	require.NoError(t, err)

	got, found := describeRuleByID(t, c, id)
	require.True(t, found)
	assert.Equal(t, int32(8081), aws.ToInt32(got.FromPort))
	assert.Equal(t, map[string]string{"k": "v"}, tagsToMap(got.Tags))
}

func TestSecurityGroupRuleTags_StableIDAcrossRevoke(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)
	first := authorizeTaggedRule(t, c, gid, false, 1000, nil)
	second := authorizeTaggedRule(t, c, gid, false, 2000, ruleTagSpec("k", "v"))

	_, err := c.RevokeSecurityGroupIngress(t.Context(), &ec2sdk.RevokeSecurityGroupIngressInput{
		GroupId: aws.String(gid), SecurityGroupRuleIds: []string{aws.ToString(first.SecurityGroupRuleId)},
	})
	require.NoError(t, err)

	got, found := describeRuleByID(t, c, aws.ToString(second.SecurityGroupRuleId))
	require.True(t, found)
	assert.Equal(t, map[string]string{"k": "v"}, tagsToMap(got.Tags))
}

func TestSecurityGroupRuleTags_RestoreLegacyRuleIDs(t *testing.T) {
	t.Parallel()

	src := ec2.NewInMemoryBackend("000000000000", "us-east-1")
	sg, err := src.CreateSecurityGroup("legacy", "legacy", "")
	require.NoError(t, err)

	for _, port := range []int{1000, 2000} {
		require.NoError(t, src.AuthorizeSecurityGroupIngress(sg.ID, []ec2.SecurityGroupRule{
			{Protocol: "tcp", IPRange: "10.0.0.0/8", FromPort: port, ToPort: port},
		}))
	}

	legacy := regexp.MustCompile(`"id"\s*:\s*"sgr-[0-9a-f]+"\s*,`).ReplaceAll(src.Snapshot(t.Context()), nil)

	dst := ec2.NewInMemoryBackend("000000000000", "us-east-1")
	require.NoError(t, dst.Restore(t.Context(), legacy))

	rules, err := dst.DescribeSecurityGroupRules(sg.ID)
	require.NoError(t, err)

	ids := make([]string, 0, len(rules))
	for _, r := range rules {
		ids = append(ids, r.SecurityGroupRuleID)
	}

	assert.Contains(t, ids, "sgr-"+sg.ID+"-in-0")
	assert.Contains(t, ids, "sgr-"+sg.ID+"-in-1")
	assert.Contains(t, ids, "sgr-"+sg.ID+"-out-0")

	_, err = dst.RevokeSecurityGroupRulesByID(sg.ID, false, []string{"sgr-" + sg.ID + "-in-0"})
	require.NoError(t, err)
	require.NoError(t, dst.CreateTags([]string{"sgr-" + sg.ID + "-in-1"}, map[string]string{"k": "v"}))

	byID, err := dst.DescribeSecurityGroupRulesByIDs([]string{"sgr-" + sg.ID + "-in-1"})
	require.NoError(t, err)
	require.Len(t, byID, 1)
	assert.Equal(t, 2000, byID[0].FromPort)
	assert.Equal(t, map[string]string{"k": "v"}, byID[0].Tags)
}

func TestSecurityGroupRuleTags_DescribeAcrossGroups(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)
	authorizeTaggedRule(t, c, gid, false, 80, ruleTagSpec("Env", "prod"))

	other, err := c.CreateSecurityGroup(t.Context(), &ec2sdk.CreateSecurityGroupInput{
		GroupName: aws.String("other"), Description: aws.String("other"),
	})
	require.NoError(t, err)

	authorizeTaggedRule(t, c, aws.ToString(other.GroupId), false, 81, ruleTagSpec("Env", "dev"))

	out, err := c.DescribeSecurityGroupRules(t.Context(), &ec2sdk.DescribeSecurityGroupRulesInput{
		Filters: []types.Filter{{Name: aws.String("tag:Env"), Values: []string{"dev"}}},
	})
	require.NoError(t, err)
	require.Len(t, out.SecurityGroupRules, 1)
	assert.Equal(t, aws.ToString(other.GroupId), aws.ToString(out.SecurityGroupRules[0].GroupId))
}
