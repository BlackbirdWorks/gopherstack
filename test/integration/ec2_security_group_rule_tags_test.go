package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sgRuleTagMap(tags []ec2types.Tag) map[string]string {
	m := make(map[string]string, len(tags))
	for _, tg := range tags {
		m[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
	}

	return m
}

// TestIntegration_EC2_SecurityGroupRule_Tags covers the terraform default_tags flow on
// aws_vpc_security_group_ingress_rule: tags given at Authorize are described back, CreateTags
// and DeleteTags accept the sgr- id, and revoking the rule leaves no tags behind.
func TestIntegration_EC2_SecurityGroupRule_Tags(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createEC2Client(t)
	ctx := t.Context()

	sg, err := client.CreateSecurityGroup(ctx, &ec2sdk.CreateSecurityGroupInput{
		GroupName:   aws.String("rule-tags-" + uuid.NewString()[:8]),
		Description: aws.String("sg rule tags"),
	})
	require.NoError(t, err)

	groupID := aws.ToString(sg.GroupId)

	t.Cleanup(func() {
		cleanupCtx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = client.DeleteSecurityGroup(cleanupCtx, &ec2sdk.DeleteSecurityGroupInput{GroupId: aws.String(groupID)})
	})

	auth, err := client.AuthorizeSecurityGroupIngress(ctx, &ec2sdk.AuthorizeSecurityGroupIngressInput{
		GroupId: aws.String(groupID),
		IpPermissions: []ec2types.IpPermission{{
			IpProtocol: aws.String("tcp"), FromPort: aws.Int32(80), ToPort: aws.Int32(80),
			IpRanges: []ec2types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
		}},
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroupRule,
			Tags:         []ec2types.Tag{{Key: aws.String("Environment"), Value: aws.String("production")}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, auth.SecurityGroupRules, 1)

	ruleID := aws.ToString(auth.SecurityGroupRules[0].SecurityGroupRuleId)
	require.NotEmpty(t, ruleID)
	assert.Equal(t, map[string]string{"Environment": "production"}, sgRuleTagMap(auth.SecurityGroupRules[0].Tags))

	describe := func() map[string]string {
		out, descErr := client.DescribeSecurityGroupRules(ctx, &ec2sdk.DescribeSecurityGroupRulesInput{
			SecurityGroupRuleIds: []string{ruleID},
		})
		require.NoError(t, descErr)
		require.Len(t, out.SecurityGroupRules, 1)

		return sgRuleTagMap(out.SecurityGroupRules[0].Tags)
	}

	assert.Equal(t, map[string]string{"Environment": "production"}, describe())

	_, err = client.CreateTags(ctx, &ec2sdk.CreateTagsInput{
		Resources: []string{ruleID},
		Tags:      []ec2types.Tag{{Key: aws.String("Team"), Value: aws.String("core")}},
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"Environment": "production", "Team": "core"}, describe())

	tagged, err := client.DescribeSecurityGroupRules(ctx, &ec2sdk.DescribeSecurityGroupRulesInput{
		Filters: []ec2types.Filter{{Name: aws.String("tag:Team"), Values: []string{"core"}}},
	})
	require.NoError(t, err)
	require.Len(t, tagged.SecurityGroupRules, 1)
	assert.Equal(t, ruleID, aws.ToString(tagged.SecurityGroupRules[0].SecurityGroupRuleId))

	dt, err := client.DescribeTags(ctx, &ec2sdk.DescribeTagsInput{
		Filters: []ec2types.Filter{{Name: aws.String("resource-id"), Values: []string{ruleID}}},
	})
	require.NoError(t, err)
	assert.Len(t, dt.Tags, 2)

	for _, tg := range dt.Tags {
		assert.Equal(t, ec2types.ResourceTypeSecurityGroupRule, tg.ResourceType)
	}

	_, err = client.DeleteTags(ctx, &ec2sdk.DeleteTagsInput{
		Resources: []string{ruleID},
		Tags:      []ec2types.Tag{{Key: aws.String("Team")}},
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"Environment": "production"}, describe())

	_, err = client.RevokeSecurityGroupIngress(ctx, &ec2sdk.RevokeSecurityGroupIngressInput{
		GroupId:              aws.String(groupID),
		SecurityGroupRuleIds: []string{ruleID},
	})
	require.NoError(t, err)

	gone, err := client.DescribeSecurityGroupRules(ctx, &ec2sdk.DescribeSecurityGroupRulesInput{
		SecurityGroupRuleIds: []string{ruleID},
	})
	require.NoError(t, err)
	assert.Empty(t, gone.SecurityGroupRules)

	left, err := client.DescribeTags(ctx, &ec2sdk.DescribeTagsInput{
		Filters: []ec2types.Filter{{Name: aws.String("resource-id"), Values: []string{ruleID}}},
	})
	require.NoError(t, err)
	assert.Empty(t, left.Tags)

	_, err = client.CreateTags(ctx, &ec2sdk.CreateTagsInput{
		Resources: []string{ruleID},
		Tags:      []ec2types.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	})
	require.Error(t, err)

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "InvalidSecurityGroupRuleId.NotFound", apiErr.ErrorCode())
}
