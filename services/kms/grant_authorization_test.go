package kms_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/testclient"
	"github.com/blackbirdworks/gopherstack/services/iam"
	"github.com/blackbirdworks/gopherstack/services/kms"
)

type grantPolicyProvider struct{ b *kms.InMemoryBackend }

func (p grantPolicyProvider) GetResourcePolicy(ctx context.Context, keyARN string) (string, error) {
	if !strings.HasPrefix(keyARN, "arn:aws:kms:") {
		return "", nil
	}

	return p.b.KeyPolicyWithGrants(ctx, keyARN)
}

func TestGrantAsAuthorizationSource(t *testing.T) {
	t.Parallel()

	const (
		granteeArn = "arn:aws:iam::000000000000:user/grantee"
		adminArn   = "arn:aws:iam::000000000000:user/admin"
	)

	tests := []struct {
		constraints *kms.GrantConstraints
		name        string
		action      string
		body        string
		ops         []string
		wantStatus  int
	}{
		{name: "no grant", action: "Encrypt", wantStatus: http.StatusBadRequest},
		{name: "granted op", action: "Encrypt", ops: []string{"Encrypt"}, wantStatus: http.StatusOK},
		{name: "other op", action: "Decrypt", ops: []string{"Encrypt"}, wantStatus: http.StatusBadRequest},
		{
			name: "subset match", action: "Encrypt", ops: []string{"Encrypt"},
			constraints: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}},
			body:        `"EncryptionContext":{"a":"1","b":"2"},`, wantStatus: http.StatusOK,
		},
		{
			name: "subset mismatch", action: "Encrypt", ops: []string{"Encrypt"},
			constraints: &kms.GrantConstraints{EncryptionContextSubset: map[string]string{"a": "1"}},
			body:        `"EncryptionContext":{"a":"2"},`, wantStatus: http.StatusBadRequest,
		},
		{
			name: "equals exact", action: "Encrypt", ops: []string{"Encrypt"},
			constraints: &kms.GrantConstraints{EncryptionContextEquals: map[string]string{"a": "1"}},
			body:        `"EncryptionContext":{"a":"1"},`, wantStatus: http.StatusOK,
		},
		{
			name: "equals extra key", action: "Encrypt", ops: []string{"Encrypt"},
			constraints: &kms.GrantConstraints{EncryptionContextEquals: map[string]string{"a": "1"}},
			body:        `"EncryptionContext":{"a":"1","b":"2"},`, wantStatus: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := kms.NewInMemoryBackend()
			h := kms.NewHandler(b)
			ctx := t.Context()

			policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + adminArn +
				`"},"Action":"kms:*","Resource":"*",` +
				`"Condition":{"ArnEquals":{"aws:PrincipalArn":"` + adminArn + `"}}}]}`
			created, err := b.CreateKey(ctx, &kms.CreateKeyInput{Policy: policy, BypassPolicyLockoutSafetyCheck: true})
			require.NoError(t, err)

			keyArn := created.KeyMetadata.Arn

			if len(tt.ops) > 0 {
				_, err = b.CreateGrant(ctx, &kms.CreateGrantInput{
					KeyID: keyArn, GranteePrincipal: granteeArn, Operations: tt.ops, Constraints: tt.constraints,
				})
				require.NoError(t, err)
			}

			iamBackend := newMockKMSIAMBackend()
			iamBackend.users["grantee"] = &iam.User{UserName: "grantee", Arn: granteeArn}
			iamBackend.keyMap["AKIAGRANTEE"] = "grantee"

			e := echo.New()
			e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
				return func(c *echo.Context) error {
					req := c.Request()
					c.SetRequest(req.WithContext(awsmeta.Set(req.Context(), awsmeta.FromRequest(req, "us-east-1"))))

					return next(c)
				}
			})
			e.Use(iam.EnforcementMiddleware(iamBackend, iam.EnforcementConfig{
				Global:            config.NewGlobalConfig("000000000000", "us-east-1", 0, 0, true, 0),
				ResourceProviders: []iam.ResourcePolicyProvider{grantPolicyProvider{b}},
				ActionExtractors:  []iam.ActionExtractor{iam.NewRegisterableActionExtractor(h)},
			}))
			e.POST("/", h.Handler())

			srv := httptest.NewServer(e)
			t.Cleanup(srv.Close)

			payload := `{` + tt.body + `"KeyId":"` + keyArn + `","Plaintext":"aGk=","CiphertextBlob":"aGk="}`
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/", strings.NewReader(payload))
			require.NoError(t, err)
			req.Header.Set("X-Amz-Target", "TrentService."+tt.action)
			req.Header.Set("Content-Type", "application/x-amz-json-1.1")
			req.Header.Set(
				"Authorization",
				"AWS4-HMAC-SHA256 Credential=AKIAGRANTEE/20260826/us-east-1/kms/aws4_request,"+
					" SignedHeaders=host, Signature=mock",
			)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
		})
	}
}
