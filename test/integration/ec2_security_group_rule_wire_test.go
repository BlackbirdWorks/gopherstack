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

// TestIntegration_EC2_SecurityGroupRule_ModifyArnPorts covers duplicate/port validation on
// ModifySecurityGroupRules, SecurityGroupRuleArn on rules, and port omission for all-protocol
// rules in DescribeSecurityGroups.
func TestIntegration_EC2_SecurityGroupRule_ModifyArnPorts(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createEC2Client(t)
	ctx := t.Context()

	sg, err := client.CreateSecurityGroup(ctx, &ec2sdk.CreateSecurityGroupInput{
		GroupName:   aws.String("rule-modify-" + uuid.NewString()[:8]),
		Description: aws.String("sg rule modify"),
	})
	require.NoError(t, err)

	groupID := aws.ToString(sg.GroupId)

	t.Cleanup(func() {
		cleanupCtx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = client.DeleteSecurityGroup(cleanupCtx, &ec2sdk.DeleteSecurityGroupInput{GroupId: aws.String(groupID)})
	})

	authorize := func(port int32) ec2types.SecurityGroupRule {
		out, authErr := client.AuthorizeSecurityGroupIngress(ctx, &ec2sdk.AuthorizeSecurityGroupIngressInput{
			GroupId: aws.String(groupID),
			IpPermissions: []ec2types.IpPermission{{
				IpProtocol: aws.String("tcp"), FromPort: aws.Int32(port), ToPort: aws.Int32(port),
				IpRanges: []ec2types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}},
			}},
		})
		require.NoError(t, authErr)
		require.Len(t, out.SecurityGroupRules, 1)

		return out.SecurityGroupRules[0]
	}

	ruleA, ruleB := authorize(80), authorize(81)
	idA := aws.ToString(ruleA.SecurityGroupRuleId)

	assert.Contains(t, aws.ToString(ruleA.SecurityGroupRuleArn), ":security-group-rule/"+idA)

	described, err := client.DescribeSecurityGroupRules(ctx, &ec2sdk.DescribeSecurityGroupRulesInput{
		SecurityGroupRuleIds: []string{idA},
	})
	require.NoError(t, err)
	require.Len(t, described.SecurityGroupRules, 1)
	assert.Equal(
		t,
		aws.ToString(ruleA.SecurityGroupRuleArn),
		aws.ToString(described.SecurityGroupRules[0].SecurityGroupRuleArn),
	)

	modify := func(id, proto string, from, to int32) error {
		_, modErr := client.ModifySecurityGroupRules(ctx, &ec2sdk.ModifySecurityGroupRulesInput{
			GroupId: aws.String(groupID),
			SecurityGroupRules: []ec2types.SecurityGroupRuleUpdate{{
				SecurityGroupRuleId: aws.String(id),
				SecurityGroupRule: &ec2types.SecurityGroupRuleRequest{
					IpProtocol: aws.String(proto), FromPort: aws.Int32(from), ToPort: aws.Int32(to),
					CidrIpv4: aws.String("10.0.0.0/8"),
				},
			}},
		})

		return modErr
	}

	tests := []struct {
		name     string
		proto    string
		wantCode string
		from, to int32
	}{
		{"duplicate", "tcp", "InvalidPermission.Duplicate", 81, 81},
		{"inverted ports", "tcp", "InvalidParameterValue", 100, 50},
		{"bad protocol", "bogus", "InvalidParameterValue", 80, 80},
	}

	for _, tt := range tests {
		var apiErr smithy.APIError

		require.ErrorAs(t, modify(idA, tt.proto, tt.from, tt.to), &apiErr, tt.name)
		assert.Equal(t, tt.wantCode, apiErr.ErrorCode(), tt.name)
	}

	require.NoError(t, modify(idA, "tcp", 82, 82))
	assert.NotEmpty(t, aws.ToString(ruleB.SecurityGroupRuleId))

	_, err = client.AuthorizeSecurityGroupIngress(ctx, &ec2sdk.AuthorizeSecurityGroupIngressInput{
		GroupId: aws.String(groupID),
		IpPermissions: []ec2types.IpPermission{{
			IpProtocol: aws.String("-1"),
			IpRanges:   []ec2types.IpRange{{CidrIp: aws.String("192.168.0.0/16")}},
		}},
	})
	require.NoError(t, err)

	groups, err := client.DescribeSecurityGroups(ctx, &ec2sdk.DescribeSecurityGroupsInput{GroupIds: []string{groupID}})
	require.NoError(t, err)
	require.Len(t, groups.SecurityGroups, 1)

	var sawAll bool

	for _, p := range groups.SecurityGroups[0].IpPermissions {
		if aws.ToString(p.IpProtocol) == "-1" {
			sawAll = true

			assert.Nil(t, p.FromPort)
			assert.Nil(t, p.ToPort)
		}
	}

	assert.True(t, sawAll)

	rules, err := client.DescribeSecurityGroupRules(ctx, &ec2sdk.DescribeSecurityGroupRulesInput{
		Filters: []ec2types.Filter{{Name: aws.String("group-id"), Values: []string{groupID}}},
	})
	require.NoError(t, err)

	for _, r := range rules.SecurityGroupRules {
		if aws.ToString(r.IpProtocol) == "-1" {
			assert.EqualValues(t, -1, aws.ToInt32(r.FromPort))
			assert.EqualValues(t, -1, aws.ToInt32(r.ToPort))
		}
	}
}
