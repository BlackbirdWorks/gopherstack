package cognitoidp_test

import (
	"context"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOAuthAuthorizeURLClientID(t *testing.T) {
	t.Parallel()

	const clientURL = "https://clients.example/app.json"

	tests := []struct {
		name     string
		clientID string
		doc      string
		redirect string
		wantOK   bool
	}{
		{name: "matching_url", clientID: clientURL, wantOK: true,
			doc: `{"client_id":"` + clientURL + `","redirect_uris":["https://app.example.com/cb"]}`},
		{name: "redirect_not_in_document", clientID: clientURL, redirect: "https://evil.example/cb",
			doc: `{"client_id":"` + clientURL + `","redirect_uris":["https://app.example.com/cb"]}`},
		{name: "document_client_id_mismatch", clientID: clientURL,
			doc: `{"client_id":"https://other.example/x","redirect_uris":["https://app.example.com/cb"]}`},
		{name: "url_outside_patterns", clientID: "https://unlisted.example/app.json",
			doc: `{"client_id":"https://unlisted.example/app.json","redirect_uris":["https://app.example.com/cb"]}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newOAuthEnv(t)

			var fetches atomic.Int32

			env.backend.SetCIMDFetcher(func(context.Context, string) ([]byte, error) {
				fetches.Add(1)

				return []byte(tt.doc), nil
			})

			policy, err := env.backend.CreateCIMDPolicy(
				env.poolID,
				env.pubID,
				"pol",
				[]string{"https://clients.example/*"},
				nil,
			)
			require.NoError(t, err)

			q := authorizeQuery(tt.clientID, "")
			if tt.redirect != "" {
				q.Set("redirect_uri", tt.redirect)
			}

			if !tt.wantOK {
				resp, _ := env.get(t, "/oauth2/authorize?"+q.Encode(), nil)
				assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

				return
			}

			verifier, challenge := pkcePair()
			q = authorizeQuery(tt.clientID, challenge)

			code := codeFrom(t, env.login(t, q))
			require.NotEmpty(t, code)

			resp, body := env.postForm(t, "/oauth2/token", url.Values{
				"grant_type": {"authorization_code"}, "client_id": {tt.clientID}, "code": {code},
				"redirect_uri": {oauthRedirect}, "code_verifier": {verifier},
			}, nil)
			require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
			assert.NotEmpty(t, jsonMap(t, body)["access_token"])

			assert.EqualValues(t, 1, fetches.Load(), "the document is fetched once and then served from the cache")

			cached, _, err := env.backend.ListClientMetadataURLs(env.poolID, policy.PolicyID, 10, "")
			require.NoError(t, err)
			require.Len(t, cached, 1)
			assert.Equal(t, tt.clientID, cached[0].URL)
		})
	}
}
