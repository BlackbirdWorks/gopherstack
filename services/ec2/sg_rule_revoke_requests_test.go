package ec2_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestRevokeSecurityGroupRules_DuplicateRequestedPermission(t *testing.T) {
	t.Parallel()

	tcp80 := ec2.SecurityGroupRule{Protocol: "tcp", IPRange: "10.0.0.0/8", FromPort: 80, ToPort: 80}
	allZero := ec2.SecurityGroupRule{Protocol: "-1", IPRange: "10.0.0.0/8"}
	allSentinel := ec2.SecurityGroupRule{Protocol: "-1", IPRange: "10.0.0.0/8", FromPort: -1, ToPort: -1}

	tests := []struct {
		name   string
		req    []ec2.SecurityGroupRule
		stored ec2.SecurityGroupRule
		egress bool
	}{
		{name: "ingress same twice", stored: tcp80, req: []ec2.SecurityGroupRule{tcp80, tcp80}},
		{name: "egress same twice", egress: true, stored: tcp80, req: []ec2.SecurityGroupRule{tcp80, tcp80}},
		{name: "ingress all protocol ports", stored: allZero, req: []ec2.SecurityGroupRule{allZero, allSentinel}},
		{
			name: "egress all protocol ports", egress: true, stored: allZero,
			req: []ec2.SecurityGroupRule{allZero, allSentinel},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := ec2.NewInMemoryBackend("000000000000", "us-east-1")
			sg, err := b.CreateSecurityGroup("dup-revoke", "dup revoke", "vpc-default")
			require.NoError(t, err)

			_, err = b.AuthorizeSecurityGroupRules(sg.ID, tt.egress, []ec2.SecurityGroupRule{tt.stored}, nil)
			require.NoError(t, err)

			var revoked []*ec2.SecurityGroupRuleDetail

			var unknown []ec2.SecurityGroupRule

			require.NotPanics(t, func() {
				if tt.egress {
					revoked, err = b.RevokeSecurityGroupEgress(sg.ID, tt.req)
				} else {
					revoked, unknown, err = b.RevokeSecurityGroupIngress(sg.ID, tt.req)
				}
			})
			require.NoError(t, err)
			assert.Empty(t, unknown)
			assert.Len(t, revoked, 1)

			left, err := b.DescribeSecurityGroupRules(sg.ID)
			require.NoError(t, err)

			for _, r := range left {
				assert.False(t, r.IsEgress == tt.egress && r.CIDRIPv4 == "10.0.0.0/8")
			}
		})
	}
}

func TestRevokeSecurityGroupRules_ReturnsEveryMatchingRule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		egress bool
	}{
		{name: "ingress"},
		{name: "egress", egress: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := ec2.NewInMemoryBackend("000000000000", "us-east-1")
			sg, err := b.CreateSecurityGroup("multi-revoke", "multi revoke", "vpc-default")
			require.NoError(t, err)

			a := ec2.SecurityGroupRule{Protocol: "tcp", IPRange: "10.0.0.0/8", FromPort: 80, ToPort: 80}
			c := ec2.SecurityGroupRule{Protocol: "tcp", IPRange: "10.0.0.0/8", FromPort: 81, ToPort: 81}

			added, err := b.AuthorizeSecurityGroupRules(sg.ID, tt.egress, []ec2.SecurityGroupRule{a, c}, nil)
			require.NoError(t, err)
			require.Len(t, added, 2)

			require.NoError(t, b.ModifySecurityGroupRules(sg.ID, []ec2.SecurityGroupRuleUpdate{{
				SecurityGroupRuleID: added[1].SecurityGroupRuleID, Protocol: "tcp", CIDRIPv4: "10.0.0.0/8",
				FromPort: 80, ToPort: 80, Description: "same permission",
			}}))

			var revoked []*ec2.SecurityGroupRuleDetail

			if tt.egress {
				revoked, err = b.RevokeSecurityGroupEgress(sg.ID, []ec2.SecurityGroupRule{a})
			} else {
				revoked, _, err = b.RevokeSecurityGroupIngress(sg.ID, []ec2.SecurityGroupRule{a})
			}

			require.NoError(t, err)

			ids := make([]string, 0, len(revoked))
			for _, r := range revoked {
				ids = append(ids, r.SecurityGroupRuleID)
			}

			assert.ElementsMatch(t, []string{added[0].SecurityGroupRuleID, added[1].SecurityGroupRuleID}, ids)
		})
	}
}

func TestDescribeSecurityGroupRulesForGroups(t *testing.T) {
	t.Parallel()

	b := ec2.NewInMemoryBackend("000000000000", "us-east-1")

	g1, err := b.CreateSecurityGroup("rules-a", "a", "vpc-default")
	require.NoError(t, err)

	g2, err := b.CreateSecurityGroup("rules-b", "b", "vpc-default")
	require.NoError(t, err)

	require.NoError(t, b.AuthorizeSecurityGroupIngress(g2.ID, []ec2.SecurityGroupRule{
		{Protocol: "tcp", IPRange: "10.0.0.0/8", FromPort: 22, ToPort: 22},
	}))

	groupsOf := func(rules []*ec2.SecurityGroupRuleDetail) map[string]int {
		m := map[string]int{}
		for _, r := range rules {
			m[r.GroupID]++
		}

		return m
	}

	tests := []struct {
		wantErr error
		want    map[string]int
		name    string
		ids     []string
	}{
		{name: "all groups", want: map[string]int{g2.ID: 2, g1.ID: 1}},
		{name: "one group", ids: []string{g2.ID}, want: map[string]int{g2.ID: 2}},
		{name: "repeated group", ids: []string{g2.ID, g2.ID}, want: map[string]int{g2.ID: 2}},
		{name: "unknown requested", ids: []string{g1.ID, "sg-missing"}, wantErr: ec2.ErrSecurityGroupNotFound},
		{name: "empty id", ids: []string{""}, wantErr: ec2.ErrInvalidParameter},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rules, descErr := b.DescribeSecurityGroupRulesForGroups(tt.ids)

			if tt.wantErr != nil {
				require.ErrorIs(t, descErr, tt.wantErr)

				return
			}

			require.NoError(t, descErr)

			got := groupsOf(rules)
			if len(tt.ids) > 0 {
				assert.Equal(t, tt.want, got)
			}

			for id, n := range tt.want {
				assert.Equal(t, n, got[id], id)
			}
		})
	}
}

func TestModifySecurityGroupRules_UnknownRuleChangesNothing(t *testing.T) {
	t.Parallel()

	b := ec2.NewInMemoryBackend("000000000000", "us-east-1")
	sg, err := b.CreateSecurityGroup("modify-atomic", "modify atomic", "vpc-default")
	require.NoError(t, err)

	added, err := b.AuthorizeSecurityGroupRules(sg.ID, false, []ec2.SecurityGroupRule{
		{Protocol: "tcp", IPRange: "10.0.0.0/8", FromPort: 80, ToPort: 80, Description: "before"},
	}, nil)
	require.NoError(t, err)

	err = b.ModifySecurityGroupRules(sg.ID, []ec2.SecurityGroupRuleUpdate{
		{
			SecurityGroupRuleID: added[0].SecurityGroupRuleID, Protocol: "tcp", CIDRIPv4: "10.0.0.0/8",
			FromPort: 80, ToPort: 80, Description: "after",
		},
		{SecurityGroupRuleID: "sgr-missing", Protocol: "tcp", FromPort: 1, ToPort: 1},
	})
	require.ErrorIs(t, err, ec2.ErrSecurityGroupRuleNotFound)

	got, err := b.DescribeSecurityGroupRulesByIDs([]string{added[0].SecurityGroupRuleID})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "before", got[0].Description)
}
