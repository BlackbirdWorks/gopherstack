package cognitoidp_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

const peopleJSON = `{"resourceName":"people/1","names":[{"displayName":"Ada L","givenName":"Ada","familyName":"L",` +
	`"metadata":{"primary":true}}],"emailAddresses":[{"value":"ada@people.example"}],` +
	`"photos":[{"url":"https://img.example/a.png"}],"phoneNumbers":[{"value":"+15550100"}],` +
	`"genders":[{"value":"female"}],"birthdays":[{"date":{"year":1990,"month":3,"day":9}}]}`

func TestGoogleFederationFetchesMappedPeopleFields(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mapping    map[string]string
		extra      map[string]string
		wantAttrs  map[string]string
		name       string
		wantFields string
	}{
		{
			name: "mapped people fields",
			mapping: map[string]string{
				"email":        "email",
				"phone_number": "phoneNumbers",
				"gender":       "genders",
				"picture":      "photos",
			},
			wantFields: "genders,phoneNumbers,photos",
			wantAttrs: map[string]string{
				"phone_number": "+15550100",
				"gender":       "female",
				"picture":      "https://img.example/a.png",
			},
		},
		{
			name:       "birthday and names",
			mapping:    map[string]string{"birthdate": "birthdays", "given_name": "names"},
			wantFields: "birthdays,names",
			wantAttrs:  map[string]string{"birthdate": "1990-03-09", "given_name": "Ada L"},
		},
		{
			name:       "id token claims only",
			mapping:    map[string]string{"email": "email", "name": "name"},
			wantFields: "",
			wantAttrs:  map[string]string{"email": "bob@corp.example", "name": "Bob"},
		},
		{
			name:       "add attributes false",
			mapping:    map[string]string{"gender": "genders"},
			extra:      map[string]string{"attributes_url_add_attributes": "false"},
			wantFields: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var fields atomic.Value

			fields.Store("")

			var calls atomic.Int32

			people := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				fields.Store(r.URL.Query().Get("personFields"))

				if r.Header.Get("Authorization") != "Bearer idp-access" {
					http.Error(w, "unauthorized", http.StatusUnauthorized)

					return
				}

				var doc map[string]any

				_ = json.Unmarshal([]byte(peopleJSON), &doc, jsonx.V1())
				_ = json.MarshalEncode(jsontext.NewEncoder(w, jsonx.V1()), doc)
			}))
			t.Cleanup(people.Close)

			idp := newFakeIDP(t)
			details := map[string]string{
				"client_id": fedClientID, "client_secret": fedSecret, "authorize_scopes": "openid email profile",
				"oidc_issuer": idp.srv.URL, "authorize_url": idp.srv.URL + "/authorize",
				"token_url": idp.srv.URL + "/token", "jwks_uri": idp.srv.URL + "/jwks",
				"attributes_url": people.URL + "/v1/people/me?personFields=",
			}
			maps.Copy(details, tt.extra)

			env := newProviderEnv(t, "Google", details, tt.mapping)
			env.idp = idp

			appQ := locationQuery(t, env.signIn(t))
			require.NotEmpty(t, appQ.Get("code"), appQ.Encode())

			assert.Equal(t, tt.wantFields, fields.Load())

			if tt.wantFields == "" {
				assert.Zero(t, calls.Load())
			}

			user := env.federatedUser(t)
			require.NotNil(t, user)

			for k, v := range tt.wantAttrs {
				assert.Equal(t, v, user.Attributes[k], k)
			}
		})
	}
}
