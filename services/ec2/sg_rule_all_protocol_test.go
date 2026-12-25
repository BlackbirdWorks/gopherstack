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
