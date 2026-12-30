package cloudformation_test

import (
	"maps"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	cfnsdk "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/services/cloudformation"
	"github.com/blackbirdworks/gopherstack/services/organizations"
)

func TestTypePolicyCrossAccountVisibility(t *testing.T) {
	t.Parallel()

	const outsider = "999988887777"

	tests := []struct {
		policy   func(orgID, orgPath string) map[string]any
		name     string
		caller   string
		wantCode string
		inOrg    bool
	}{
		{name: "no policy", caller: "member", wantCode: "TypeNotFoundException"},
		{
			name: "owner without policy", caller: awsmeta.DefaultAccount,
			policy: nil,
		},
		{
			name: "account principal", caller: "member",
			policy: func(string, string) map[string]any {
				return map[string]any{"Principal": map[string]any{"AWS": "member"}}
			},
		},
		{
			name: "other account", caller: outsider,
			policy: func(string, string) map[string]any {
				return map[string]any{"Principal": map[string]any{"AWS": "member"}}
			},
			wantCode: "TypeNotFoundException",
		},
		{
			name: "root arn principal", caller: "member",
			policy: func(string, string) map[string]any {
				return map[string]any{"Principal": map[string]any{"AWS": "arn:aws:iam::member:root"}}
			},
		},
		{
			name: "org id member", caller: "member", inOrg: true,
			policy: func(orgID, _ string) map[string]any {
				return map[string]any{
					"Principal": "*",
					"Condition": map[string]any{"StringEquals": map[string]any{"aws:PrincipalOrgID": orgID}},
				}
			},
		},
		{
			name: "org id non member", caller: outsider, inOrg: true, wantCode: "TypeNotFoundException",
			policy: func(orgID, _ string) map[string]any {
				return map[string]any{
					"Principal": "*",
					"Condition": map[string]any{"StringEquals": map[string]any{"aws:PrincipalOrgID": orgID}},
				}
			},
		},
		{
			name: "org path wildcard", caller: "member", inOrg: true,
			policy: func(_, orgPath string) map[string]any {
				return map[string]any{
					"Principal": "*",
					"Condition": map[string]any{
						"ForAnyValue:StringLike": map[string]any{
							"aws:PrincipalOrgPaths": orgPath[:len(orgPath)-1] + "*",
						},
					},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			org := organizations.NewInMemoryBackend(awsmeta.DefaultAccount, rtTestRegion)
			o, root, err := org.CreateOrganization("ALL")
			require.NoError(t, err)

			ou, err := org.CreateOrganizationalUnit(root.ID, "eng", nil)
			require.NoError(t, err)

			status, err := org.CreateAccount("m@example.com", "m", "OrganizationAccountAccessRole", "ALLOW", nil)
			require.NoError(t, err)
			require.NoError(t, org.MoveAccount(status.AccountID, root.ID, ou.ID))

			member := status.AccountID
			path, err := org.OrganizationPathForAccount(member)
			require.NoError(t, err)
			assert.Equal(t, o.ID+"/"+root.ID+"/"+ou.ID+"/", path)

			caller := tt.caller
			if caller == "member" {
				caller = member
			}

			backend := cloudformation.NewInMemoryBackend()
			backend.SetOrganizationsDirectory(org)

			owner := orgTypePolicyClient(t, backend, awsmeta.DefaultAccount)
			arn := registerPrivateType(t, owner)

			if tt.policy != nil {
				doc := policyDoc(t, func(st map[string]any) {
					maps.Copy(st, tt.policy(o.ID, path))

					if p, ok := st["Principal"].(map[string]any); ok {
						st["Principal"] = map[string]any{"AWS": []string{replaceMember(p["AWS"], member)}}
					}
				}, arn)
				_, err = owner.PutTypePolicy(t.Context(), &cfnsdk.PutTypePolicyInput{
					Type: types.RegistryTypeResource, TypeName: aws.String("MyOrg::Storage::Bucket"),
					PolicyDocument: aws.String(doc),
				})
				require.NoError(t, err)
			}

			_, err = orgTypePolicyClient(
				t,
				backend,
				caller,
			).DescribeType(t.Context(), &cfnsdk.DescribeTypeInput{Arn: aws.String(arn)})
			if tt.wantCode != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, apiCode(err))

				return
			}

			require.NoError(t, err)
		})
	}
}

func replaceMember(v any, member string) string {
	s, _ := v.(string)
	if s == "member" {
		return member
	}

	return "arn:aws:iam::" + member + ":root"
}
