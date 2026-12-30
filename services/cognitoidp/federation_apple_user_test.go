package cognitoidp_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppleFederationReadsUserFormField(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantName  any
		wantEmail any
		name      string
		user      string
		idTokenEm bool
	}{
		{
			name:      "fills_missing_name",
			user:      `{"name":{"firstName":"Ada","lastName":"Lovelace"},"email":"ada@apple.example"}`,
			wantName:  "Ada Lovelace",
			wantEmail: "ada@apple.example",
		},
		{name: "id_token_email_wins", idTokenEm: true,
			user:     `{"name":{"firstName":"Ada","lastName":"Lovelace"},"email":"other@apple.example"}`,
			wantName: "Ada Lovelace", wantEmail: "bob@corp.example"},
		{name: "no_user_field", wantName: nil, wantEmail: "bob@corp.example", idTokenEm: true},
		{name: "malformed_user_field", user: `{`, wantName: nil, wantEmail: "bob@corp.example", idTokenEm: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			require.NoError(t, err)

			der, err := x509.MarshalPKCS8PrivateKey(key)
			require.NoError(t, err)

			idp := newFakeIDP(t)
			idp.claims = map[string]any{}

			if tt.idTokenEm {
				idp.claims["email"] = "bob@corp.example"
			}

			env := newProviderEnv(t, "SignInWithApple", map[string]string{
				"client_id":        fedClientID,
				"team_id":          "TEAM123",
				"key_id":           "KEY456",
				"private_key":      string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
				"authorize_scopes": "email name",
				"oidc_issuer":      idp.srv.URL,
				"authorize_url":    idp.srv.URL + "/authorize",
				"token_url":        idp.srv.URL + "/token",
				"jwks_uri":         idp.srv.URL + "/jwks",
			}, map[string]string{"email": "email", "name": "name", "username": "sub"})
			env.idp = idp
			idp.secretOK = func(string) bool { return true }

			q := authorizeQuery(env.clientID, "")
			q.Set("identity_provider", fedProvider)

			authResp, _ := env.get(t, "/oauth2/authorize?"+q.Encode(), nil)
			cb, err := url.Parse(env.viaIDP(t, authResp))
			require.NoError(t, err)

			form := cb.Query()
			if tt.user != "" {
				form.Set("user", tt.user)
			}

			resp, _ := env.postForm(t, "/oauth2/idpresponse", form, nil)
			appQ := locationQuery(t, resp)
			require.NotEmpty(t, appQ.Get("code"), appQ.Encode())

			claims := env.verifyAgainstJWKS(t, env.redeem(t, appQ.Get("code"))["id_token"].(string))
			assert.Equal(t, tt.wantName, claims["name"])

			assert.Equal(t, tt.wantEmail, claims["email"])
		})
	}
}

func TestAppleFederationUnsignedFieldCannotSelectUser(t *testing.T) {
	t.Parallel()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	idp := newFakeIDP(t)
	idp.claims = map[string]any{}

	env := newProviderEnv(t, "SignInWithApple", map[string]string{
		"client_id":        fedClientID,
		"team_id":          "TEAM123",
		"key_id":           "KEY456",
		"private_key":      string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"authorize_scopes": "email name",
		"oidc_issuer":      idp.srv.URL,
		"authorize_url":    idp.srv.URL + "/authorize",
		"token_url":        idp.srv.URL + "/token",
		"jwks_uri":         idp.srv.URL + "/jwks",
	}, map[string]string{"username": "name"})
	env.idp = idp
	idp.secretOK = func(string) bool { return true }

	q := authorizeQuery(env.clientID, "")
	q.Set("identity_provider", fedProvider)

	authResp, _ := env.get(t, "/oauth2/authorize?"+q.Encode(), nil)
	cb, err := url.Parse(env.viaIDP(t, authResp))
	require.NoError(t, err)

	form := cb.Query()
	form.Set("user", `{"name":{"firstName":"Ada","lastName":"Lovelace"}}`)

	resp, _ := env.postForm(t, "/oauth2/idpresponse", form, nil)
	appQ := locationQuery(t, resp)
	assert.Empty(t, appQ.Get("code"))
	assert.NotEmpty(t, appQ.Get("error"))
}
