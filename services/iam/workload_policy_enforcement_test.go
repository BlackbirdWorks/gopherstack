package iam_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/services/iam"
)

func TestWorkloadProviderResourcePolicyEnforced(t *testing.T) {
	t.Parallel()

	const (
		allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"}]}`
		denyGet  = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",` +
			`"Action":"iam:GetWorkloadIdentityProvider","Resource":"*"}]}`
	)

	tests := []struct {
		name       string
		policy     string
		wantStatus int
	}{
		{name: "no policy", wantStatus: http.StatusOK},
		{name: "deny statement", policy: denyGet, wantStatus: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := iam.NewInMemoryBackend()
			_, err := b.CreateUser("alice", "/", "")
			require.NoError(t, err)
			require.NoError(t, b.PutUserPolicy("alice", "all", allowAll))

			key, err := b.CreateAccessKey("alice")
			require.NoError(t, err)

			prov, err := b.CreateWorkloadIdentityProvider(iam.CreateWorkloadIdentityProviderInput{
				ProviderName: "p", Scheme: "NONE",
			})
			require.NoError(t, err)

			if tt.policy != "" {
				require.NoError(t, b.PutWorkloadIdentityProviderResourcePolicy(prov.Arn, tt.policy))
			}

			e := echo.New()
			e.Use(iam.EnforcementMiddleware(b, iam.EnforcementConfig{
				Global:            config.NewGlobalConfig("000000000000", "us-east-1", 0, 0, false, 0),
				ResourceProviders: []iam.ResourcePolicyProvider{iam.RoleTrustPolicyProvider{Roles: b, Workloads: b}},
			}))
			e.Any("/*", func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })

			form := url.Values{
				"Action": {"GetWorkloadIdentityProvider"}, "Version": {"2010-05-08"},
				"WorkloadIdentityProviderArn": {prov.Arn},
			}
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("Authorization",
				"AWS4-HMAC-SHA256 Credential="+key.AccessKeyID+"/20230101/us-east-1/iam/aws4_request")

			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
		})
	}
}
