package ec2_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func modifyUpdate(id, proto string, from, to int32) types.SecurityGroupRuleUpdate {
	return types.SecurityGroupRuleUpdate{
		SecurityGroupRuleId: aws.String(id),
		SecurityGroupRule: &types.SecurityGroupRuleRequest{
			IpProtocol: aws.String(proto), FromPort: aws.Int32(from), ToPort: aws.Int32(to),
			CidrIpv4: aws.String("10.0.0.0/8"),
		},
	}
}

func TestModifySecurityGroupRules_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		updates  func(a, b string) []types.SecurityGroupRuleUpdate
		wantPort map[string]int32
		name     string
		wantCode string
	}{
		{
			name: "valid change",
			updates: func(a, _ string) []types.SecurityGroupRuleUpdate {
				return []types.SecurityGroupRuleUpdate{modifyUpdate(a, "tcp", 81, 81)}
			},
			wantPort: map[string]int32{"a": 81, "b": 82},
		},
		{
			name: "identical to self",
			updates: func(a, _ string) []types.SecurityGroupRuleUpdate {
				return []types.SecurityGroupRuleUpdate{modifyUpdate(a, "tcp", 80, 80)}
			},
			wantPort: map[string]int32{"a": 80, "b": 82},
		},
		{
			name: "duplicate of sibling",
			updates: func(a, _ string) []types.SecurityGroupRuleUpdate {
				return []types.SecurityGroupRuleUpdate{modifyUpdate(a, "tcp", 82, 82)}
			},
			wantCode: "InvalidPermission.Duplicate",
			wantPort: map[string]int32{"a": 80, "b": 82},
		},
		{
			name: "batch duplicate changes nothing",
			updates: func(a, b string) []types.SecurityGroupRuleUpdate {
				return []types.SecurityGroupRuleUpdate{
					modifyUpdate(a, "tcp", 90, 90),
					modifyUpdate(b, "tcp", 90, 90),
				}
			},
			wantCode: "InvalidPermission.Duplicate",
			wantPort: map[string]int32{"a": 80, "b": 82},
		},
		{
			name: "inverted ports",
			updates: func(a, _ string) []types.SecurityGroupRuleUpdate {
				return []types.SecurityGroupRuleUpdate{modifyUpdate(a, "tcp", 100, 50)}
			},
			wantCode: "InvalidParameterValue",
			wantPort: map[string]int32{"a": 80, "b": 82},
		},
		{
			name: "port out of range",
			updates: func(a, _ string) []types.SecurityGroupRuleUpdate {
				return []types.SecurityGroupRuleUpdate{modifyUpdate(a, "tcp", 0, 70000)}
			},
			wantCode: "InvalidParameterValue",
			wantPort: map[string]int32{"a": 80, "b": 82},
		},
		{
			name: "bad protocol",
			updates: func(a, _ string) []types.SecurityGroupRuleUpdate {
				return []types.SecurityGroupRuleUpdate{modifyUpdate(a, "bogus", 80, 80)}
			},
			wantCode: "InvalidParameterValue",
			wantPort: map[string]int32{"a": 80, "b": 82},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)
			a := aws.ToString(authorizeTaggedRule(t, c, gid, false, 80, nil).SecurityGroupRuleId)
			b := aws.ToString(authorizeTaggedRule(t, c, gid, false, 82, nil).SecurityGroupRuleId)

			_, err := c.ModifySecurityGroupRules(t.Context(), &ec2sdk.ModifySecurityGroupRulesInput{
				GroupId: aws.String(gid), SecurityGroupRules: tt.updates(a, b),
			})

			if tt.wantCode != "" {
				var apiErr smithy.APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode())
			} else {
				require.NoError(t, err)
			}

			gotA, _ := describeRuleByID(t, c, a)
			gotB, _ := describeRuleByID(t, c, b)
			assert.Equal(t, tt.wantPort["a"], aws.ToInt32(gotA.FromPort))
			assert.Equal(t, tt.wantPort["b"], aws.ToInt32(gotB.FromPort))
		})
	}
}
