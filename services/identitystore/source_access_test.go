package identitystore_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	identitystoresdk "github.com/aws/aws-sdk-go-v2/service/identitystore"
	identitystoretypes "github.com/aws/aws-sdk-go-v2/service/identitystore/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSourceAccess(t *testing.T) {
	t.Parallel()

	const store = "d-1234567890"

	tests := []struct {
		name   string
		config identitystoretypes.NetworkConfiguration
		denied bool
	}{
		{"vpce required no allow list", identitystoretypes.NetworkConfiguration{
			VpceAccessRequired: aws.Bool(true),
		}, true},
		{"vpce required other cidr", identitystoretypes.NetworkConfiguration{
			VpceAccessRequired: aws.Bool(true), ApiAllowSourceIps: []string{"10.0.0.0/8"},
		}, true},
		{"vpce required matching cidr", identitystoretypes.NetworkConfiguration{
			VpceAccessRequired: aws.Bool(true), ApiAllowSourceIps: []string{"127.0.0.0/8"},
		}, false},
		{"vpce required matching address", identitystoretypes.NetworkConfiguration{
			VpceAccessRequired: aws.Bool(true), ApiAllowSourceIps: []string{"127.0.0.1"},
		}, false},
		{"restricted vpcs no allow list", identitystoretypes.NetworkConfiguration{
			VpceAccessRequired:    aws.Bool(false),
			ApiRestrictSourceVpcs: []string{"arn:aws:ec2:us-east-1:123456789012:vpc/vpc-0123456789abcdef0"},
		}, true},
		{"vpce optional with other cidr", identitystoretypes.NetworkConfiguration{
			VpceAccessRequired: aws.Bool(false), ApiAllowSourceIps: []string{"10.0.0.0/8"},
		}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newRealClient(t)
			_, err := c.CreateGroup(t.Context(), &identitystoresdk.CreateGroupInput{
				IdentityStoreId: aws.String(store), DisplayName: aws.String("g"),
			})
			require.NoError(t, err)

			_, err = c.UpdateIdentityStore(t.Context(), &identitystoresdk.UpdateIdentityStoreInput{
				IdentityStoreId: aws.String(store), NetworkConfiguration: &tt.config,
			})
			require.NoError(t, err)

			_, err = c.ListGroups(t.Context(), &identitystoresdk.ListGroupsInput{IdentityStoreId: aws.String(store)})
			if !tt.denied {
				require.NoError(t, err)

				return
			}

			var denied *identitystoretypes.AccessDeniedException
			require.ErrorAs(t, err, &denied)
			assert.NotEmpty(t, aws.ToString(denied.Message))
		})
	}
}
