package cognitoidp_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	cognitoidpsdk "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDescribeIdentityProviderDerivedDetails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		details map[string]string
		want    map[string]string
		name    string
		ptype   types.IdentityProviderTypeType
		absent  []string
	}{
		{
			name:  "google",
			ptype: types.IdentityProviderTypeTypeGoogle,
			details: map[string]string{
				"client_id":        "g",
				"client_secret":    "s",
				"authorize_scopes": "email profile openid",
			},
			want: map[string]string{
				"attributes_url":                "https://people.googleapis.com/v1/people/me?personFields=",
				"attributes_url_add_attributes": "true",
				"authorize_url":                 "https://accounts.google.com/o/oauth2/v2/auth",
				"oidc_issuer":                   "https://accounts.google.com",
				"token_request_method":          "POST",
				"token_url":                     "https://www.googleapis.com/oauth2/v4/token",
			},
		},
		{name: "amazon", ptype: types.IdentityProviderTypeTypeLoginWithAmazon,
			details: map[string]string{"client_id": "a", "client_secret": "s", "authorize_scopes": "profile"},
			want: map[string]string{
				"attributes_url": "https://api.amazon.com/user/profile", "attributes_url_add_attributes": "false",
				"authorize_url": "https://www.amazon.com/ap/oa", "token_request_method": "POST",
				"token_url": "https://api.amazon.com/auth/o2/token",
			}},
		{name: "apple", ptype: types.IdentityProviderTypeTypeSignInWithApple,
			details: map[string]string{"client_id": "c", "key_id": "k", "team_id": "t", "private_key": "pk",
				"authorize_scopes": "email name"},
			absent: []string{"private_key"},
			want: map[string]string{
				"attributes_url_add_attributes": "false", "authorize_url": "https://appleid.apple.com/auth/authorize",
				"oidc_issuer": "https://appleid.apple.com", "token_request_method": "POST",
				"token_url": "https://appleid.apple.com/auth/token", "key_id": "k", "team_id": "t",
			}},
		{
			name:  "facebook default version",
			ptype: types.IdentityProviderTypeTypeFacebook,
			details: map[string]string{
				"client_id":        "f",
				"client_secret":    "s",
				"authorize_scopes": "public_profile, email",
			},
			want: map[string]string{
				"api_version": "v17.0", "attributes_url": "https://graph.facebook.com/v17.0/me?fields=",
				"attributes_url_add_attributes": "true", "authorize_url": "https://www.facebook.com/v17.0/dialog/oauth",
				"token_request_method": "GET", "token_url": "https://graph.facebook.com/v17.0/oauth/access_token",
			},
		},
		{name: "facebook pinned version", ptype: types.IdentityProviderTypeTypeFacebook,
			details: map[string]string{"client_id": "f", "client_secret": "s", "api_version": "v19.0"},
			want: map[string]string{
				"api_version": "v19.0", "authorize_url": "https://www.facebook.com/v19.0/dialog/oauth",
				"token_url": "https://graph.facebook.com/v19.0/oauth/access_token",
			}},
		{name: "oidc", ptype: types.IdentityProviderTypeTypeOidc,
			details: map[string]string{
				"client_id": "o", "client_secret": "s", "oidc_issuer": "https://auth.example.com",
				"authorize_url": "https://auth.example.com/authorize", "token_url": "https://auth.example.com/token",
				"jwks_uri": "https://auth.example.com/jwks", "attributes_url": "https://auth.example.com/userInfo",
			},
			want: map[string]string{"attributes_url_add_attributes": "false"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSessionEnv(t, types.UserPoolTierTypeEssentials)

			_, err := env.client.CreateIdentityProvider(t.Context(), &cognitoidpsdk.CreateIdentityProviderInput{
				UserPoolId: aws.String(env.poolID), ProviderName: aws.String("idp"), ProviderType: tt.ptype,
				ProviderDetails: tt.details,
			})
			require.NoError(t, err)

			out, err := env.client.DescribeIdentityProvider(t.Context(), &cognitoidpsdk.DescribeIdentityProviderInput{
				UserPoolId: aws.String(env.poolID), ProviderName: aws.String("idp"),
			})
			require.NoError(t, err)

			got := out.IdentityProvider.ProviderDetails
			for k, v := range tt.want {
				assert.Equal(t, v, got[k], k)
			}

			for _, k := range tt.absent {
				assert.NotContains(t, got, k)
			}
		})
	}
}

func TestDescribeSAMLProviderDerivedDetails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		encrypted string
		wantCert  bool
	}{
		{name: "encrypted responses", encrypted: "true", wantCert: true},
		{name: "plain responses", encrypted: "false"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSAMLEnvWith(t, false, nil, map[string]string{"EncryptedResponses": tt.encrypted})
			client := newTestCognitoIDPClient(t, env.handler)

			out, err := client.DescribeIdentityProvider(t.Context(), &cognitoidpsdk.DescribeIdentityProviderInput{
				UserPoolId: aws.String(env.poolID), ProviderName: aws.String(fedProvider),
			})
			require.NoError(t, err)

			got := out.IdentityProvider.ProviderDetails
			assert.NotEmpty(t, got["SSORedirectBindingURI"])

			if tt.wantCert {
				assert.NotEmpty(t, got["ActiveEncryptionCertificate"])
			} else {
				assert.NotContains(t, got, "ActiveEncryptionCertificate")
			}
		})
	}
}

func TestDescribeProviderDetailsDiscoverEndpoints(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ptype types.IdentityProviderTypeType
		name  string
		want  []string
		byURL bool
	}{
		{name: "oidc issuer discovery", ptype: types.IdentityProviderTypeTypeOidc,
			want: []string{"authorize_url", "token_url", "jwks_uri"}},
		{name: "saml metadata url", ptype: types.IdentityProviderTypeTypeSaml, byURL: true,
			want: []string{"SSORedirectBindingURI"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				poolID string
				client *cognitoidpsdk.Client
				name   string
			)

			if tt.ptype == types.IdentityProviderTypeTypeSaml {
				env := newSAMLEnvWith(t, tt.byURL, nil, nil)
				poolID, client, name = env.poolID, newTestCognitoIDPClient(t, env.handler), fedProvider
			} else {
				idp := newFakeIDP(t)
				env := newFedEnv(t, idp, []string{fedProvider}, false)
				poolID, client, name = env.poolID, newTestCognitoIDPClient(t, env.handler), fedProvider
			}

			out, err := client.DescribeIdentityProvider(t.Context(), &cognitoidpsdk.DescribeIdentityProviderInput{
				UserPoolId: aws.String(poolID), ProviderName: aws.String(name),
			})
			require.NoError(t, err)

			for _, k := range tt.want {
				assert.NotEmpty(t, out.IdentityProvider.ProviderDetails[k], k)
			}
		})
	}
}
