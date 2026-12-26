package ec2_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

func TestSecurityGroupRule_ARN(t *testing.T) {
	t.Parallel()

	c, _, gid := newSGRuleEnv(t)
	rule := authorizeTaggedRule(t, c, gid, false, 80, nil)
	id := aws.ToString(rule.SecurityGroupRuleId)
	want := "arn:aws:ec2:us-east-1:000000000000:security-group-rule/" + id

	assert.Equal(t, want, aws.ToString(rule.SecurityGroupRuleArn))

	got, found := describeRuleByID(t, c, id)
	require.True(t, found)
	assert.Equal(t, want, aws.ToString(got.SecurityGroupRuleArn))
}

func TestDescribeSecurityGroups_AllProtocolPortsOmitted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		perm     types.IpPermission
		wantNil  bool
		wantFrom int32
	}{
		{"all protocol", types.IpPermission{IpProtocol: aws.String("-1")}, true, 0},
		{
			"tcp",
			types.IpPermission{IpProtocol: aws.String("tcp"), FromPort: aws.Int32(443), ToPort: aws.Int32(443)},
			false, 443,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _, gid := newSGRuleEnv(t)
			tt.perm.IpRanges = []types.IpRange{{CidrIp: aws.String("10.0.0.0/8")}}

			_, err := c.AuthorizeSecurityGroupIngress(t.Context(), &ec2sdk.AuthorizeSecurityGroupIngressInput{
				GroupId: aws.String(gid), IpPermissions: []types.IpPermission{tt.perm},
			})
			require.NoError(t, err)

			out, err := c.DescribeSecurityGroups(
				t.Context(),
				&ec2sdk.DescribeSecurityGroupsInput{GroupIds: []string{gid}},
			)
			require.NoError(t, err)
			require.Len(t, out.SecurityGroups, 1)
			require.Len(t, out.SecurityGroups[0].IpPermissions, 1)

			p := out.SecurityGroups[0].IpPermissions[0]
			if tt.wantNil {
				assert.Nil(t, p.FromPort)
				assert.Nil(t, p.ToPort)
			} else {
				assert.Equal(t, tt.wantFrom, aws.ToInt32(p.FromPort))
			}

			egress := out.SecurityGroups[0].IpPermissionsEgress
			require.Len(t, egress, 1)
			assert.Nil(t, egress[0].FromPort)
			assert.Nil(t, egress[0].ToPort)

			rules, err := c.DescribeSecurityGroupRules(t.Context(), &ec2sdk.DescribeSecurityGroupRulesInput{
				Filters: []types.Filter{{Name: aws.String("group-id"), Values: []string{gid}}},
			})
			require.NoError(t, err)

			for _, r := range rules.SecurityGroupRules {
				if aws.ToString(r.IpProtocol) == "-1" {
					assert.EqualValues(t, -1, aws.ToInt32(r.FromPort))
					assert.EqualValues(t, -1, aws.ToInt32(r.ToPort))
				}
			}
		})
	}
}

func TestSeededDefaultGroup_Egress(t *testing.T) {
	t.Parallel()

	const stableID = "sgr-0defa17e9e6000001"

	tests := []struct {
		name     string
		revoke   bool
		wantRule bool
	}{
		{"fresh", false, true},
		{"revoked stays revoked after restore", true, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackend()
			rules, err := b.DescribeSecurityGroupRules("sg-default")
			require.NoError(t, err)
			require.Len(t, rules, 1)
			assert.Equal(t, stableID, rules[0].SecurityGroupRuleID)
			assert.True(t, rules[0].IsEgress)
			assert.Equal(t, "0.0.0.0/0", rules[0].CIDRIPv4)
			assert.Equal(t, "-1", rules[0].Protocol)

			if tt.revoke {
				_, err = b.RevokeSecurityGroupRulesByID("sg-default", true, []string{stableID})
				require.NoError(t, err)
			}

			b2 := newTestBackend()
			require.NoError(t, b2.Restore(t.Context(), b.Snapshot(t.Context())))

			rules, err = b2.DescribeSecurityGroupRules("sg-default")
			require.NoError(t, err)

			if tt.wantRule {
				require.Len(t, rules, 1)
				assert.Equal(t, stableID, rules[0].SecurityGroupRuleID)
			} else {
				assert.Empty(t, rules)
			}
		})
	}
}

func TestRestore_PrunesOrphanTags(t *testing.T) {
	t.Parallel()

	b := newTestBackend()
	data := b.Snapshot(t.Context())

	var raw map[string]jsontext.Value
	require.NoError(t, json.Unmarshal(data, &raw, jsonx.V1()))

	raw["tags"] = jsontext.Value(`{
		"vpc-gone":{"Name":"x"},
		"i-gone":{"Name":"x"},
		"sgr-gone":{"Name":"x"},
		"sg-default":{"Name":"keep"},
		"zzz-unknown":{"Name":"keep"}
	}`)

	patched, err := json.Marshal(raw, jsonx.V1())
	require.NoError(t, err)

	b2 := newTestBackend()
	require.NoError(t, b2.Restore(t.Context(), patched))

	entries := b2.DescribeTags(nil)
	ids := make([]string, 0, len(entries))

	for _, e := range entries {
		ids = append(ids, e.ResourceID)
	}

	assert.ElementsMatch(t, []string{"sg-default", "zzz-unknown"}, ids)
}
