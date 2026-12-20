package s3_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/credcheck"
	"github.com/blackbirdworks/gopherstack/pkgs/sdktest"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

func credServer(t *testing.T, store *credcheck.Store) *httptest.Server {
	t.Helper()

	handler, _ := newTestHandler(t)
	handler.SetCredentialStore(store)

	e := echo.New()
	registry := service.NewRegistry()
	require.NoError(t, registry.Register(handler))
	e.Use(service.NewServiceRouter(registry).RouteHandler())
	credcheck.RegisterRoutes(e, store)

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	return srv
}

func credClient(t *testing.T, url, key, secret string) *sdk_s3.Client {
	t.Helper()

	cfg, err := awscfg.LoadDefaultConfig(
		t.Context(),
		awscfg.WithRegion("us-east-1"),
		awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(key, secret, "")),
	)
	require.NoError(t, err)

	return sdk_s3.NewFromConfig(cfg, func(o *sdk_s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(url)
		o.HTTPClient = sdktest.PlainBodyHTTPClient()
	})
}

func TestCredentialCheckSDK(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      string
		secret   string
		wantCode string
	}{
		{name: "accepted no secret", key: "AKIAOPEN", secret: "anything"},
		{name: "unknown key", key: "AKIAOTHER", secret: "x", wantCode: "InvalidAccessKeyId"},
		{name: "good signature", key: "AKIASIGNED", secret: "s3cr3t"},
		{name: "bad signature", key: "AKIASIGNED", secret: "wrong", wantCode: "SignatureDoesNotMatch"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := credcheck.New(true, map[string]string{"AKIAOPEN": "", "AKIASIGNED": "s3cr3t"})
			srv := credServer(t, store)
			c := credClient(t, srv.URL, tt.key, tt.secret)

			_, err := c.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{Bucket: aws.String("cred-bucket")})
			if tt.wantCode == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantCode)
			assert.Contains(t, err.Error(), "403")
		})
	}
}

func TestCredentialCheckRaw(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		auth   string
		query  string
		code   string
		status int
	}{
		{name: "no auth", status: http.StatusForbidden, code: "AccessDenied"},
		{name: "malformed auth", auth: "garbage", status: http.StatusForbidden, code: "AccessDenied"},
		{
			name: "unknown key header", status: http.StatusForbidden, code: "InvalidAccessKeyId",
			auth: "AWS4-HMAC-SHA256 Credential=AKIANOPE/20260101/us-east-1/s3/aws4_request," +
				" SignedHeaders=host, Signature=ab",
		},
		{
			name: "unknown key presigned", status: http.StatusForbidden, code: "InvalidAccessKeyId",
			query: "?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
				"&X-Amz-Credential=AKIANOPE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := credServer(t, credcheck.New(true, map[string]string{"AKIAOPEN": ""}))
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/"+tt.query, nil)
			require.NoError(t, err)

			if tt.auth != "" {
				req.Header.Set("Authorization", tt.auth)
			}

			resp, err := srv.Client().Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()

			buf := make([]byte, 1024)
			n, _ := resp.Body.Read(buf)

			assert.Equal(t, tt.status, resp.StatusCode)
			assert.Contains(t, string(buf[:n]), "<Code>"+tt.code+"</Code>")
		})
	}
}

func TestCredentialCheckControlRoute(t *testing.T) {
	t.Parallel()

	store := credcheck.New(true, map[string]string{"AKIASEED": ""})
	srv := credServer(t, store)
	c := credClient(t, srv.URL, "AKIANEW", "x")

	_, err := c.ListBuckets(t.Context(), &sdk_s3.ListBucketsInput{})
	require.ErrorContains(t, err, "InvalidAccessKeyId")

	store.Put("AKIANEW", "")
	_, err = c.ListBuckets(t.Context(), &sdk_s3.ListBucketsInput{})
	require.NoError(t, err)

	require.True(t, store.Delete("AKIANEW"))
	_, err = c.ListBuckets(t.Context(), &sdk_s3.ListBucketsInput{})
	require.ErrorContains(t, err, "InvalidAccessKeyId")

	store.Put("AKIANEW", "")
	store.Reset()
	assert.Equal(t, []credcheck.Entry{{AccessKeyID: "AKIASEED"}}, store.Entries())
}

func TestCredentialCheckOffByDefault(t *testing.T) {
	t.Parallel()

	handler, _ := newTestHandler(t)
	rec := doRequest(handler, http.MethodGet, "/", nil, nil)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Nil(t, handler.CredentialStore())
}
