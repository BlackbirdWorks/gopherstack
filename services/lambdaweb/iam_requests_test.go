package lambdaweb_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/lambdaweb"
)

const (
	apiRoot  = "/2025-03-07/web-functions/"
	appARN   = "arn:aws:lambda:us-east-1:" + testAccountID + ":web-function/app"
	roleBody = `"serviceConfig":{"executionRoleArn":"` + roleARN + `"}`
)

func TestHandler_IAMRequestChecks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		path   string
		body   string
		region string
		want   []string
	}{
		{
			name: "revision top level config with empty nested config", method: http.MethodPost,
			path: apiRoot + "app/revisions", body: `{"revisionConfig":{},` + roleBody + `}`,
			want: []string{"|" + appARN, "iam:PassRole|" + roleARN},
		},
		{
			name: "create function reads nested config", method: http.MethodPut, path: apiRoot,
			body: `{"functionName":"app","revisionConfig":{` + roleBody + `}}`,
			want: []string{"|" + appARN, "iam:PassRole|" + roleARN},
		},
		{name: "unparsable body adds nothing", method: http.MethodPut, path: apiRoot, body: `{`},
		{name: "no dependent resources", method: http.MethodPost, path: apiRoot + "app/revisions", body: `{}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := lambdaweb.NewHandler(lambdaweb.NewInMemoryBackend(testAccountID))
			h.AccountID, h.DefaultRegion = testAccountID, testRegion

			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.region != "" {
				req.Header.Set("X-Amz-Region", tc.region)
			}

			var got []string
			for _, c := range h.IAMRequestChecks(req, testAccountID, testRegion) {
				got = append(got, c.Action+"|"+c.ResourceARN)
			}

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestHandler_IAMResourceARN(t *testing.T) {
	t.Parallel()

	esc := url.PathEscape(appARN)
	euApp := "arn:aws:lambda:eu-west-1:" + testAccountID + ":web-function/app"

	otherARN := "arn:aws:lambda:" + testRegion + ":111111111111:web-function/app"

	tests := []struct {
		name      string
		method    string
		path      string
		region    string
		principal string
		want      string
	}{
		{name: "function by name", method: http.MethodGet, path: apiRoot + "app", want: appARN},
		{
			name: "name resolves in the backend account", method: http.MethodGet, path: apiRoot + "app",
			principal: "222222222222", want: appARN,
		},
		{
			name: "revision by name resolves in the backend account", method: http.MethodGet,
			path: apiRoot + "app/revisions/r1", principal: "222222222222", want: appARN + "/revision/r1",
		},
		{
			name: "arn keeps its own account", method: http.MethodGet, path: apiRoot + url.PathEscape(otherARN),
			principal: "222222222222", want: otherARN,
		},
		{
			name: "endpoint arn keeps its own account", method: http.MethodGet,
			path: apiRoot + url.PathEscape(otherARN) + "/endpoints/prod", principal: "222222222222",
			want: otherARN + "/endpoint/prod",
		},
		{
			name: "revision by function arn", method: http.MethodGet, path: apiRoot + esc + "/revisions/r1",
			want: appARN + "/revision/r1",
		},
		{
			name: "endpoint by function arn", method: http.MethodPatch, path: apiRoot + esc + "/endpoints/prod",
			want: appARN + "/endpoint/prod",
		},
		{
			name: "revision by revision arn", method: http.MethodGet,
			path: apiRoot + "app/revisions/" + url.PathEscape(appARN+"/revision/r1"), want: appARN + "/revision/r1",
		},
		{
			name: "request region", method: http.MethodGet, path: apiRoot + "app", region: "eu-west-1", want: euApp,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := lambdaweb.NewHandler(lambdaweb.NewInMemoryBackend(testAccountID))
			h.AccountID, h.DefaultRegion = testAccountID, testRegion

			req := httptest.NewRequest(tc.method, "http://x"+tc.path, nil)
			req.URL.RawPath = tc.path

			if tc.region != "" {
				req.Header.Set("X-Amz-Region", tc.region)
			}

			require.NotEmpty(t, tc.want)
			principal := tc.principal
			if principal == "" {
				principal = testAccountID
			}

			assert.Equal(t, tc.want, h.IAMResourceARN(req, principal, testRegion))
		})
	}
}

const (
	aliasRef = "alias/app-key"
	canonKey = "arn:aws:kms:us-east-1:" + testAccountID + ":key/11111111-2222-3333-4444-555555555555"
)

type aliasKeys struct{}

func (aliasKeys) CheckKey(context.Context, string, string) error { return nil }

func (aliasKeys) ResolveKey(_ context.Context, _, ref string) (string, error) {
	if ref == aliasRef {
		return canonKey, nil
	}

	return ref, nil
}

func TestHandler_IAMRequestChecksAuthorizeCanonicalKey(t *testing.T) {
	t.Parallel()

	body := `{"functionName":"app","revisionConfig":{"kmsKeyArn":"` + aliasRef + `"}}`

	tests := []struct {
		name string
		keys lambdaweb.KeyChecker
		want string
	}{
		{name: "alias resolves to the key", keys: aliasKeys{}, want: canonKey},
		{name: "no resolver keeps the reference", keys: okKeys{}, want: aliasRef},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := lambdaweb.NewInMemoryBackend(testAccountID)
			b.SetKeyChecker(tc.keys)

			h := lambdaweb.NewHandler(b)
			h.AccountID, h.DefaultRegion = testAccountID, testRegion

			req := httptest.NewRequest(http.MethodPut, apiRoot, strings.NewReader(body))

			var got []string

			for _, c := range h.IAMRequestChecks(req, testAccountID, testRegion) {
				if strings.HasPrefix(c.Action, "kms:") {
					got = append(got, c.ResourceARN)
				}
			}

			assert.Equal(t, []string{tc.want, tc.want, tc.want}, got)
		})
	}
}

type regionKeys struct{}

func (regionKeys) CheckKey(context.Context, string, string) error { return nil }

func (regionKeys) ResolveKey(_ context.Context, region, ref string) (string, error) {
	if ref == aliasRef {
		return "arn:aws:kms:" + region + ":" + testAccountID + ":key/" + region, nil
	}

	return ref, nil
}

func TestHandler_IAMRequestChecksRevisionKeyUsesFunctionRegion(t *testing.T) {
	t.Parallel()

	euApp := "arn:aws:lambda:eu-west-1:" + testAccountID + ":web-function/app"
	body := `{"kmsKeyArn":"` + aliasRef + `"}`

	tests := []struct {
		name string
		path string
		want string
	}{
		{name: "function arn region", path: apiRoot + url.PathEscape(euApp) + "/revisions", want: "eu-west-1"},
		{name: "function name uses request region", path: apiRoot + "app/revisions", want: testRegion},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := lambdaweb.NewInMemoryBackend(testAccountID)
			b.SetKeyChecker(regionKeys{})

			h := lambdaweb.NewHandler(b)
			h.AccountID, h.DefaultRegion = testAccountID, testRegion

			req := httptest.NewRequest(http.MethodPost, "http://x"+tc.path, strings.NewReader(body))
			req.URL.RawPath = tc.path

			var got []string

			for _, c := range h.IAMRequestChecks(req, testAccountID, testRegion) {
				if strings.HasPrefix(c.Action, "kms:") {
					got = append(got, c.ResourceARN)
				}
			}

			key := "arn:aws:kms:" + tc.want + ":" + testAccountID + ":key/" + tc.want
			assert.Equal(t, []string{key, key, key}, got)
		})
	}
}
