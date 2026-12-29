package sts_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/testclient"
	"github.com/blackbirdworks/gopherstack/services/iam"
	"github.com/blackbirdworks/gopherstack/services/sts"
)

func TestSessionPoliciesEnforced(t *testing.T) {
	t.Parallel()

	allowIdentity := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:*","Resource":"*"}]}`
	allowOnly := func(action string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"` + action + `","Resource":"*"}]}`
	}
	denyAction := func(action string) string {
		return `{"Version":"2012-10-17","Statement":[` +
			`{"Effect":"Allow","Action":"*","Resource":"*"},` +
			`{"Effect":"Deny","Action":"` + action + `","Resource":"*"}]}`
	}

	tests := []struct {
		name       string
		assume     string
		action     string
		scoped     []string
		policyArns []string
		wantStatus int
	}{
		{name: "no session policy", action: "GetCallerIdentity", wantStatus: http.StatusOK},
		{
			name: "scoped allows action", scoped: []string{allowOnly("sts:GetCallerIdentity")},
			action: "GetCallerIdentity", wantStatus: http.StatusOK,
		},
		{
			name: "scoped omits action", scoped: []string{allowOnly("s3:*")},
			action: "GetCallerIdentity", wantStatus: http.StatusForbidden,
		},
		{
			name: "scoped explicit deny", scoped: []string{denyAction("sts:GetCallerIdentity")},
			action: "GetCallerIdentity", wantStatus: http.StatusForbidden,
		},
		{
			name: "every layer must allow", scoped: []string{allowOnly("sts:*"), allowOnly("s3:*")},
			action: "GetCallerIdentity", wantStatus: http.StatusForbidden,
		},
		{
			name: "assume role policy omits action", assume: allowOnly("s3:*"),
			action: "GetCallerIdentity", wantStatus: http.StatusForbidden,
		},
		{
			name: "policy arn omits action", policyArns: []string{"arn:aws:iam::000000000000:policy/OnlyS3"},
			action: "GetCallerIdentity", wantStatus: http.StatusForbidden,
		},
		{
			name: "policy arn allows action", policyArns: []string{"arn:aws:iam::000000000000:policy/StsOK"},
			action: "GetCallerIdentity", wantStatus: http.StatusOK,
		},
		{
			name: "policy arn unresolved", policyArns: []string{"arn:aws:iam::000000000000:policy/Missing"},
			action: "GetCallerIdentity", wantStatus: http.StatusForbidden,
		},
		{
			name: "assume role policy allows action", assume: allowOnly("sts:GetCallerIdentity"),
			action: "GetCallerIdentity", wantStatus: http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := sts.NewInMemoryBackend()

			assumed, err := b.AssumeRole(&sts.AssumeRoleInput{
				RoleArn: "arn:aws:iam::000000000000:role/TestRole", RoleSessionName: "sess", Policy: tt.assume,
				PolicyArns: tt.policyArns,
			})
			require.NoError(t, err)

			creds := assumed.AssumeRoleResult.Credentials

			for _, doc := range tt.scoped {
				caller := b.LookupSession(creds.AccessKeyID, creds.SessionToken)
				out, serr := b.GetScopedCredentials(&sts.GetScopedCredentialsInput{CallerSession: caller, Policy: doc})
				require.NoError(t, serr)

				creds = out.GetScopedCredentialsResult.Credentials
			}

			iamBackend := newMockSTSIAMBackend()
			iamBackend.policies["TestRole"] = []string{allowIdentity}
			iamBackend.managed = map[string]string{
				"arn:aws:iam::000000000000:policy/OnlyS3": allowOnly("s3:*"),
				"arn:aws:iam::000000000000:policy/StsOK":  allowOnly("sts:*"),
			}

			e := echo.New()
			e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
				return func(c *echo.Context) error {
					req := c.Request()
					meta := awsmeta.FromRequest(req, "us-east-1")
					meta.Principal, _ = b.ResolvePrincipal(req.Context(), creds.AccessKeyID, creds.SessionToken)
					c.SetRequest(req.WithContext(awsmeta.Set(req.Context(), meta)))

					return next(c)
				}
			})
			e.Use(iam.EnforcementMiddleware(iamBackend, iam.EnforcementConfig{
				Global: config.NewGlobalConfig("000000000000", "us-east-1", 0, 0, true, 0),
			}))
			e.POST("/", sts.NewHandler(b).Handler())

			srv := httptest.NewServer(e)
			t.Cleanup(srv.Close)

			form := url.Values{"Action": {tt.action}, "Version": {"2011-06-15"}}
			body := strings.NewReader(form.Encode())
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/", body)
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("X-Amz-Security-Token", creds.SessionToken)
			req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+creds.AccessKeyID+
				"/20260826/us-east-1/sts/aws4_request, SignedHeaders=host, Signature=mock")

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
		})
	}
}
