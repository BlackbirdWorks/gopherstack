package cognitoidp_test

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/cognitoidp"
)

func TestHostedLoginPausedByRecovery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		paused bool
		login  bool
	}{
		{name: "answer while paused", paused: true},
		{name: "answer while running", paused: false},
		{name: "enrol at login while paused", paused: true, login: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newHostedMFAEnv(t)
			env.requireMFA(t)

			pause := func() {
				env.offset.Add(int64(time.Hour))
				defer env.offset.Add(-int64(time.Hour))

				_, err := env.backend.InitiatePointInTimeRecovery(env.poolID, time.Now().Add(30*time.Minute))
				require.NoError(t, err)
			}

			q := authorizeQuery(env.webID, "")

			if tt.login {
				pause()

				loginURL := "/login?" + q.Encode()
				_, page := env.get(t, loginURL, nil)
				csrf := between(string(page), `name="_csrf" value="`, `"`)

				resp, body := env.postForm(t, loginURL, url.Values{
					"username": {oauthUser}, "password": {oauthPassword}, "_csrf": {csrf},
				}, nil)
				assert.Equal(t, http.StatusOK, resp.StatusCode)
				assert.NotContains(t, string(body), `name="challenge"`)

				return
			}

			step, name := env.startChallenge(t, q, oauthUser, oauthPassword)
			step, html := env.page(t, step, name, "000000")
			secret := between(html, `id="totp-secret">`, `</code>`)
			require.NotEmpty(t, secret)

			if tt.paused {
				pause()
			}

			code, err := cognitoidp.GenerateTOTPCode(secret, time.Now())
			require.NoError(t, err)

			resp, body := env.submit(t, step, name, code)

			if tt.paused {
				assert.Equal(t, http.StatusOK, resp.StatusCode)
				assert.Empty(t, resp.Header.Get("Location"), body)

				return
			}

			assert.Equal(t, http.StatusFound, resp.StatusCode, body)
		})
	}
}
