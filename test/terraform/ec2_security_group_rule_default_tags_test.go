package terraform_test

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2svc "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// defaultTagsProviderBlock is providerBlock with provider-level default_tags, the
// setup that made aws_vpc_security_group_*_rule and aws_key_pair plans drift.
func defaultTagsProviderBlock(addr string) string {
	return strings.Replace(
		providerBlock(addr),
		`provider "aws" {`,
		"provider \"aws\" {\n  default_tags {\n    tags = {\n      Environment = \"production\"\n    }\n  }\n",
		1,
	)
}

// TestTerraform_Ec2SecurityGroupRuleDefaultTags applies standalone security group
// rules and a key pair under default_tags, requires an empty plan, then changes a
// resource tag (CreateTags on sgr-/key- ids) and requires an empty plan again.
func TestTerraform_Ec2SecurityGroupRuleDefaultTags(t *testing.T) {
	t.Parallel()

	tests := []tfTestCase{
		{
			name:    "default tags",
			fixture: "ec2-security-group-rule-default-tags",
			noDrift: true,
			setup: func(t *testing.T, _ string) map[string]any {
				t.Helper()

				vars := vpcCIDRVars(t)
				vars["Prefix"] = "sgrdt-" + uuid.NewString()[:8]
				vars["Tier"] = "web"

				return vars
			},
			update: map[string]any{"Tier": "app"},
			verify: func(t *testing.T, ctx context.Context, vars map[string]any) {
				t.Helper()

				verifyRuleDefaultTags(ctx, t, createEC2Client(t), vars["Prefix"].(string), "web")
			},
			verifyUpdate: func(t *testing.T, ctx context.Context, vars map[string]any) {
				t.Helper()

				verifyRuleDefaultTags(ctx, t, createEC2Client(t), vars["Prefix"].(string), "app")
			},
			providerFn: defaultTagsProviderBlock,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runTFTest(t, tc)
		})
	}
}

func verifyRuleDefaultTags(ctx context.Context, t *testing.T, client *ec2svc.Client, prefix, tier string) {
	t.Helper()

	groups, err := client.DescribeSecurityGroups(ctx, &ec2svc.DescribeSecurityGroupsInput{
		Filters: []ec2types.Filter{{Name: aws.String("group-name"), Values: []string{prefix + "-a"}}},
	})
	require.NoError(t, err)
	require.Len(t, groups.SecurityGroups, 1)

	gid := aws.ToString(groups.SecurityGroups[0].GroupId)

	rules, err := client.DescribeSecurityGroupRules(ctx, &ec2svc.DescribeSecurityGroupRulesInput{
		Filters: []ec2types.Filter{{Name: aws.String("group-id"), Values: []string{gid}}},
	})
	require.NoError(t, err)
	assert.Len(t, rules.SecurityGroupRules, 4)

	for _, r := range rules.SecurityGroupRules {
		got := map[string]string{}
		for _, tg := range r.Tags {
			got[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
		}

		assert.Equal(t, "production", got["Environment"], aws.ToString(r.SecurityGroupRuleId))

		if aws.ToString(r.CidrIpv4) == "10.0.0.0/8" {
			assert.Equal(t, tier, got["Tier"])
		}
	}

	keys, err := client.DescribeKeyPairs(ctx, &ec2svc.DescribeKeyPairsInput{KeyNames: []string{prefix + "-key"}})
	require.NoError(t, err)
	require.Len(t, keys.KeyPairs, 1)

	kt := map[string]string{}
	for _, tg := range keys.KeyPairs[0].Tags {
		kt[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
	}

	assert.Equal(t, map[string]string{"Environment": "production", "Tier": tier}, kt)
}
