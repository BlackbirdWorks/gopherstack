package rum_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsrum "github.com/aws/aws-sdk-go-v2/service/rum"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/rum"
)

func TestIAMResourceARNAndConditionKeys(t *testing.T) {
	t.Parallel()

	b := rum.NewInMemoryBackend(testAccount, testRegion)
	f := newFixtureFromBackend(t, b)
	id := f.createMonitor(t, "web")
	h := rum.NewHandler(b)

	tests := []struct {
		name      string
		method    string
		path      string
		body      string
		wantARN   string
		wantAlias string
	}{
		{name: "by name", method: http.MethodGet, path: "/appmonitor/web", wantARN: monitorARN("web")},
		{name: "policy", method: http.MethodPut, path: "/appmonitor/web/policy", wantARN: monitorARN("web")},
		{name: "metrics", method: http.MethodGet, path: "/rummetrics/web/metrics", wantARN: monitorARN("web")},
		{
			name:    "tags",
			method:  http.MethodGet,
			path:    "/tags/" + url.PathEscape(monitorARN("web")),
			wantARN: monitorARN("web"),
		},
		{
			name: "put events by id", method: http.MethodPost, path: "/appmonitors/" + id,
			body: `{"Alias":"mobile"}`, wantARN: monitorARN("web"), wantAlias: "mobile",
		},
		{name: "unknown id", method: http.MethodPost, path: "/appmonitors/missing", body: `{}`},
		{name: "list", method: http.MethodPost, path: "/appmonitors", body: `{}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))

			assert.Equal(t, tt.wantARN, h.IAMResourceARN(req, testAccount, testRegion))
			assert.Equal(t, tt.wantAlias, h.IAMConditionKeys(req)["rum:alias"])
		})
	}
}

func TestResourcePolicyByARN(t *testing.T) {
	t.Parallel()

	f := newFixture(t)
	f.createMonitor(t, "web")
	f.createMonitor(t, "plain")

	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
		`"Action":"rum:PutRumEvents","Resource":"*"}]}`
	_, err := f.client.PutResourcePolicy(t.Context(), &awsrum.PutResourcePolicyInput{
		Name: aws.String("web"), PolicyDocument: aws.String(doc),
	})
	require.NoError(t, err)

	tests := []struct {
		name string
		arn  string
		want string
	}{
		{name: "with policy", arn: monitorARN("web"), want: doc},
		{name: "without policy", arn: monitorARN("plain")},
		{name: "unknown monitor", arn: monitorARN("none")},
		{name: "other account", arn: "arn:aws:rum:us-east-1:999999999999:appmonitor/web"},
		{name: "other region", arn: "arn:aws:rum:eu-west-1:" + testAccount + ":appmonitor/web"},
		{name: "foreign service", arn: "arn:aws:s3:::web"},
		{name: "not an arn", arn: "web"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.JSONEq(t, orEmptyDoc(tt.want), orEmptyDoc(f.backend.ResourcePolicy(tt.arn)))
		})
	}
}

func orEmptyDoc(s string) string {
	if s == "" {
		return `null`
	}

	return s
}
