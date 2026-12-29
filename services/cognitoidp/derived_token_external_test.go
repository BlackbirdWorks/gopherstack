package cognitoidp_test

import (
	"crypto/rand"
	"crypto/rsa"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cognitoidpsdk "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetDerivedTokenSAML2(t *testing.T) {
	t.Parallel()

	otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	tests := []struct {
		provider string
		name     string
		wantErr  string
		opts     samlOpts
		actor    bool
	}{
		{name: "linked_user", opts: samlOpts{unsolicit: true}, provider: fedProvider},
		{name: "as_actor", opts: samlOpts{unsolicit: true}, provider: fedProvider, actor: true},
		{name: "bad_signature", opts: samlOpts{unsolicit: true, signKey: otherKey}, provider: fedProvider,
			wantErr: "NotAuthorizedException"},
		{name: "expired", opts: samlOpts{unsolicit: true, expires: -time.Hour}, provider: fedProvider,
			wantErr: "NotAuthorizedException"},
		{name: "wrong_audience", opts: samlOpts{unsolicit: true, audience: "urn:other"}, provider: fedProvider,
			wantErr: "NotAuthorizedException"},
		{name: "unlinked_identity", opts: samlOpts{unsolicit: true, nameID: "carol@corp.example"},
			provider: fedProvider, wantErr: "NotAuthorizedException"},
		{name: "unknown_provider", opts: samlOpts{unsolicit: true}, provider: "Nope",
			wantErr: "ResourceNotFoundException"},
		{name: "garbage_token", opts: samlOpts{unsolicit: true, mutate: func(string) string { return "not xml" }},
			provider: fedProvider, wantErr: "NotAuthorizedException"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newSAMLEnv(t, false)
			require.NoError(t, env.backend.AdminLinkProviderForUser(
				env.poolID, oauthUser, fedProvider, "NameID", samlNameID))

			client := newTestCognitoIDPClient(t, env.handler)
			token := env.idp.response("", env.acs(), env.poolID, &tt.opts)

			in := &cognitoidpsdk.GetDerivedTokenInput{
				ClientId: aws.String(env.clientID), SubjectToken: aws.String(token),
				SubjectTokenType: types.TokenTypeIdentifierTypeSaml2, SubjectTokenProviderName: aws.String(tt.provider),
			}
			if tt.actor {
				in.ActorToken, in.ActorTokenType = aws.String(token), types.TokenTypeIdentifierTypeSaml2
				in.ActorTokenProviderName = aws.String(tt.provider)
			}

			out, callErr := client.GetDerivedToken(t.Context(), in)
			if tt.wantErr != "" {
				require.Error(t, callErr)
				requireCognitoErrorCode(t, callErr, tt.wantErr)

				return
			}

			require.NoError(t, callErr)

			claims := unverifiedClaims(t, aws.ToString(out.IssuedToken))
			assert.Equal(t, "access", claims["token_use"])
			assert.NotEmpty(t, claims["sub"])

			if tt.actor {
				act, ok := claims["act"].(map[string]any)
				require.True(t, ok)
				assert.Equal(t, samlNameID, act["sub"])
				assert.Equal(t, samlEntityID, act["iss"])
			}
		})
	}
}

func TestGetDerivedTokenOIDCIDToken(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate  func(c jwt.MapClaims)
		name    string
		wantErr string
		access  bool
	}{
		{name: "linked_user", mutate: func(jwt.MapClaims) {}},
		{
			name:    "wrong_audience",
			mutate:  func(c jwt.MapClaims) { c["aud"] = "other" },
			wantErr: "NotAuthorizedException",
		},
		{name: "expired", mutate: func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() },
			wantErr: "NotAuthorizedException"},
		{name: "unlinked", mutate: func(c jwt.MapClaims) { c["sub"] = "stranger" }, wantErr: "NotAuthorizedException"},
		{name: "access_token_type", mutate: func(jwt.MapClaims) {}, access: true, wantErr: "InvalidParameterException"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			idp := newFakeIDP(t)
			env := newFedEnv(t, idp, []string{fedProvider}, true)
			require.NoError(
				t,
				env.backend.AdminLinkProviderForUser(env.poolID, oauthUser, fedProvider, "sub", fedSubject),
			)

			claims := jwt.MapClaims{
				"iss": idp.srv.URL, "aud": fedClientID, "sub": fedSubject, "exp": time.Now().Add(time.Hour).Unix(),
			}
			tt.mutate(claims)

			tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
			tok.Header["kid"] = fedKID

			signed, err := tok.SignedString(idp.key)
			require.NoError(t, err)

			tokenType := types.TokenTypeIdentifierTypeIdToken
			if tt.access {
				tokenType = types.TokenTypeIdentifierTypeAccessToken
			}

			client := newTestCognitoIDPClient(t, env.handler)

			out, err := client.GetDerivedToken(t.Context(), &cognitoidpsdk.GetDerivedTokenInput{
				ClientId: aws.String(env.clientID), SubjectToken: aws.String(signed),
				SubjectTokenType: tokenType, SubjectTokenProviderName: aws.String(fedProvider),
			})
			if tt.wantErr != "" {
				require.Error(t, err)
				requireCognitoErrorCode(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.NotEmpty(t, unverifiedClaims(t, aws.ToString(out.IssuedToken))["sub"])
		})
	}
}
