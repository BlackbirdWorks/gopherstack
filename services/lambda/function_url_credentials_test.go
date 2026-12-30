package lambda_test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/lambda"
)

const (
	urlCredKey     = "AKIAEDGEUSER"
	urlCredSecret  = "edge-user-secret"
	urlCredSession = "session-token"
)

func urlCredResolver(accessKeyID, sessionToken string) (string, bool) {
	switch accessKeyID {
	case urlCredKey:
		return urlCredSecret, true
	case "ASIAEDGESESSION":
		return urlCredSecret, sessionToken == urlCredSession
	}

	return "", false
}

func TestFunctionURLAuth_AccessKeyLookup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      string
		secret   string
		token    string
		target   string
		resolver bool
		want     int
	}{
		{name: "iam user key", key: urlCredKey, secret: urlCredSecret, resolver: true, want: http.StatusOK},
		{name: "iam user wrong secret", key: urlCredKey, secret: "test", resolver: true, want: http.StatusForbidden},
		{name: "unknown key static secret", key: "AKIADOESNOTEXIST0000", secret: "test", resolver: true, want: 403},
		{name: "unknown key no resolver", key: urlCredKey, secret: urlCredSecret, want: http.StatusForbidden},
		{name: "default credential", key: "test", secret: "test", resolver: true, want: http.StatusOK},
		{name: "default credential no resolver", key: "test", secret: "test", want: http.StatusOK},
		{name: "default key wrong secret", key: "test", secret: "nope", resolver: true, want: http.StatusForbidden},
		{
			name: "session with token", key: "ASIAEDGESESSION", secret: urlCredSecret, token: urlCredSession,
			resolver: true, want: http.StatusOK,
		},
		{
			name: "session wrong token", key: "ASIAEDGESESSION", secret: urlCredSecret, token: "other",
			resolver: true, want: http.StatusForbidden,
		},
		{
			name: "escaped path", key: urlCredKey, secret: urlCredSecret, target: "/api/v1/users/a%40b.c",
			resolver: true, want: http.StatusOK,
		},
		{
			name: "raw at path", key: urlCredKey, secret: urlCredSecret, target: "/api/v1/users/a@b.c",
			resolver: true, want: http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newURLHostEnv(t, "AWS_IAM", "", nil, `{"statusCode":200,"body":"ok"}`)
			bk, ok := env.h.Backend.(*lambda.InMemoryBackend)
			require.True(t, ok)

			bk.SetCredentialResolver(nil)

			if tt.resolver {
				bk.SetCredentialResolver(urlCredResolver)
			}

			target := tt.target
			if target == "" {
				target = "/"
			}

			req := env.request(t, http.MethodGet, env.host, target, "")
			sum := sha256.Sum256(nil)
			creds := aws.Credentials{AccessKeyID: tt.key, SecretAccessKey: tt.secret, SessionToken: tt.token}
			require.NoError(t, v4.NewSigner().SignHTTP(
				t.Context(), creds, req, hex.EncodeToString(sum[:]), "lambda", "us-east-1", time.Now(),
			))

			rec := env.do(t, req)
			assert.Equal(t, tt.want, rec.Code)

			if tt.want == http.StatusForbidden {
				assert.Equal(t, "AccessDeniedException", rec.Header().Get("X-Amzn-Errortype"))
				assert.Contains(t, rec.Body.String(), "Forbidden")
			}
		})
	}
}
