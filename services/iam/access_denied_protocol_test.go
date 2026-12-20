package iam_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/smithy-go/encoding/cbor"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/iam"
)

type fixedAction struct{ action, resource string }

func (f fixedAction) IAMAction(*http.Request) string { return f.action }

func (f fixedAction) IAMResourceARN(*http.Request, string, string) string { return f.resource }

func TestEnforcementMiddleware_AccessDeniedProtocol(t *testing.T) {
	t.Parallel()

	tests := []struct {
		header      map[string]string
		name        string
		action      string
		wantType    string
		wantContent string
	}{
		{
			name:        "rest json",
			action:      "rum:ListAppMonitors",
			wantType:    "AccessDeniedException",
			wantContent: "application/json",
		},
		{
			name:        "s3vectors",
			action:      "s3vectors:ListVectorBuckets",
			wantType:    "AccessDeniedException",
			wantContent: "application/json",
		},
		{
			name:        "rpc v2 cbor",
			action:      "marketplaceentitlementservice:GetEntitlements",
			header:      map[string]string{"Smithy-Protocol": "rpc-v2-cbor"},
			wantContent: "application/cbor",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := newMockEnforcementBackend()
			backend.users["alice"] = &iam.User{UserName: "alice"}
			backend.keyMap["AKIAPROTO"] = "alice"
			backend.policies["alice"] = []string{}

			e := echo.New()
			e.Use(iam.EnforcementMiddleware(backend, iam.EnforcementConfig{
				ActionExtractors: []iam.ActionExtractor{fixedAction{action: tt.action}},
			}))
			e.Any("/*", func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })

			req := httptest.NewRequest(http.MethodPost, "/ListThings", strings.NewReader("{}"))
			req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIAPROTO/20230101/us-east-1/svc/aws4_request")

			for k, v := range tt.header {
				req.Header.Set(k, v)
			}

			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			require.Equal(t, http.StatusForbidden, rec.Code)
			assert.Contains(t, rec.Header().Get("Content-Type"), tt.wantContent)

			if tt.wantType != "" {
				assert.Equal(t, tt.wantType, rec.Header().Get("X-Amzn-Errortype"))

				return
			}

			val, err := cbor.Decode(rec.Body.Bytes())
			require.NoError(t, err)

			m, ok := val.(cbor.Map)
			require.True(t, ok)
			assert.Equal(t, cbor.String("AccessDeniedException"), m["__type"])
		})
	}
}

func TestEnforcementMiddleware_ExtractorResourceARN(t *testing.T) {
	t.Parallel()

	const (
		bucketARN = "arn:aws:s3vectors:us-east-1:000000000000:bucket/b1"
		doc       = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"*","Resource":"*"}]}`
	)

	tests := []struct {
		name       string
		resource   string
		wantStatus int
	}{
		{name: "policy attached", resource: bucketARN, wantStatus: http.StatusForbidden},
		{
			name:       "other resource",
			resource:   "arn:aws:s3vectors:us-east-1:000000000000:bucket/b2",
			wantStatus: http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := newMockEnforcementBackend()
			backend.users["alice"] = &iam.User{UserName: "alice"}
			backend.keyMap["AKIARES"] = "alice"
			backend.policies["alice"] = []string{
				`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3vectors:*","Resource":"*"}]}`,
			}

			e := echo.New()
			e.Use(iam.EnforcementMiddleware(backend, iam.EnforcementConfig{
				ActionExtractors: []iam.ActionExtractor{
					fixedAction{action: "s3vectors:GetVectorBucket", resource: tt.resource},
				},
				ResourceProviders: []iam.ResourcePolicyProvider{
					&mockResourceProvider{policies: map[string]string{bucketARN: doc}},
				},
			}))
			e.Any("/*", func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })

			req := httptest.NewRequest(http.MethodPost, "/GetVectorBucket", strings.NewReader("{}"))
			req.Header.Set(
				"Authorization",
				"AWS4-HMAC-SHA256 Credential=AKIARES/20230101/us-east-1/s3vectors/aws4_request",
			)

			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
		})
	}
}
