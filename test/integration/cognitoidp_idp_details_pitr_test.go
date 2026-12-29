package integration_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cognitoidpsdk "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	cognitotypes "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	kmssdk "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_CognitoIDP_IdentityProviderDerivedDetails(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createCognitoIDPClient(t)
	ctx := t.Context()

	pool, err := client.CreateUserPool(ctx, &cognitoidpsdk.CreateUserPoolInput{PoolName: aws.String("idp-details")})
	require.NoError(t, err)

	tests := []struct {
		details map[string]string
		update  map[string]string
		want    map[string]string
		name    string
		ptype   cognitotypes.IdentityProviderTypeType
	}{
		{name: "google", ptype: cognitotypes.IdentityProviderTypeTypeGoogle,
			details: map[string]string{"client_id": "g", "client_secret": "s", "authorize_scopes": "email"},
			want: map[string]string{
				"attributes_url_add_attributes": "true", "oidc_issuer": "https://accounts.google.com",
				"token_url": "https://www.googleapis.com/oauth2/v4/token", "token_request_method": "POST",
			}},
		{
			name:    "facebook",
			ptype:   cognitotypes.IdentityProviderTypeTypeFacebook,
			details: map[string]string{"client_id": "f", "client_secret": "s", "authorize_scopes": "email"},
			update: map[string]string{
				"client_id":        "f",
				"client_secret":    "s",
				"authorize_scopes": "email",
				"api_version":      "v19.0",
			},
			want: map[string]string{
				"api_version": "v19.0", "authorize_url": "https://www.facebook.com/v19.0/dialog/oauth",
				"token_request_method": "GET",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			created, cerr := client.CreateIdentityProvider(ctx, &cognitoidpsdk.CreateIdentityProviderInput{
				UserPoolId: pool.UserPool.Id, ProviderName: aws.String(tt.name), ProviderType: tt.ptype,
				ProviderDetails: tt.details,
			})
			require.NoError(t, cerr)
			assert.Contains(t, created.IdentityProvider.ProviderDetails, "token_url")

			if tt.update != nil {
				_, uerr := client.UpdateIdentityProvider(ctx, &cognitoidpsdk.UpdateIdentityProviderInput{
					UserPoolId: pool.UserPool.Id, ProviderName: aws.String(tt.name), ProviderDetails: tt.update,
				})
				require.NoError(t, uerr)
			}

			out, derr := client.DescribeIdentityProvider(ctx, &cognitoidpsdk.DescribeIdentityProviderInput{
				UserPoolId: pool.UserPool.Id, ProviderName: aws.String(tt.name),
			})
			require.NoError(t, derr)

			for k, v := range tt.want {
				assert.Equal(t, v, out.IdentityProvider.ProviderDetails[k], k)
			}
		})
	}
}

func TestIntegration_CognitoIDP_PointInTimeRecoveryDisabledKey(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createCognitoIDPClient(t)
	kms := createKMSClient(t)
	ctx := t.Context()

	key, err := kms.CreateKey(ctx, &kmssdk.CreateKeyInput{})
	require.NoError(t, err)

	pool, err := client.CreateUserPool(ctx, &cognitoidpsdk.CreateUserPoolInput{
		PoolName: aws.String("pitr-cmk"), UserPoolTier: cognitotypes.UserPoolTierTypeEssentials,
		KeyConfiguration: &cognitotypes.KeyConfigurationType{
			KeyType: cognitotypes.EncryptionKeyTypeCustomerManagedKey, KmsKeyArn: key.KeyMetadata.Arn,
		},
	})
	require.NoError(t, err)

	_, err = kms.DisableKey(ctx, &kmssdk.DisableKeyInput{KeyId: key.KeyMetadata.KeyId})
	require.NoError(t, err)

	_, err = client.InitiatePointInTimeRecovery(ctx, &cognitoidpsdk.InitiatePointInTimeRecoveryInput{
		UserPoolId: pool.UserPool.Id, RestoreTimestamp: aws.Time(time.Now().Add(-time.Hour)),
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "InvalidParameterException")
	assert.Contains(t, err.Error(), "KMS key")
}
