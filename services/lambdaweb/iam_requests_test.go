package lambdaweb_test

import (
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

	tests := []struct {
		name   string
		method string
		path   string
		region string
		want   string
	}{
		{name: "function by name", method: http.MethodGet, path: apiRoot + "app", want: appARN},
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
			assert.Equal(t, tc.want, h.IAMResourceARN(req, testAccountID, testRegion))
		})
	}
}
