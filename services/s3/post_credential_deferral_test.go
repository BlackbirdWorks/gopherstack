package s3_test

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/httpclient"
)

const (
	formCT      = "multipart/form-data; boundary=XB"
	unknownAuth = "AWS4-HMAC-SHA256 Credential=AKIAUNKNOWN/20260101/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host, Signature=00"
	validForm = "--XB\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nk\r\n" +
		"--XB\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\nx\r\n--XB--\r\n"
)

func rawRequest(t *testing.T, method, url, host, ctype, auth, body string) (int, string) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)

	if host != "" {
		req.Host = host
	}

	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}

	if auth != "" {
		req.Header.Set("Authorization", auth)
	}

	resp, err := httpclient.New(10 * time.Second).Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(out)
}

func TestPostObject_CredentialCheckHasNoBypass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		method   string
		path     string
		ctype    string
		auth     string
		body     string
		wantBody string
	}{
		{"post object path", http.MethodPost, "/post-bkt/key", formCT, "", validForm, "AccessDenied"},
		{"post uploads query", http.MethodPost, "/post-bkt/key?uploads", formCT, "", validForm, "AccessDenied"},
		{"post delete query", http.MethodPost, "/post-bkt?delete", formCT, "", validForm, "AccessDenied"},
		{"post root", http.MethodPost, "/", formCT, "", validForm, "AccessDenied"},
		{"post root slashes", http.MethodPost, "//", formCT, "", validForm, "AccessDenied"},
		{"post non multipart", http.MethodPost, "/post-bkt", "application/xml", "", "<x/>", "AccessDenied"},
		{"post unknown auth", http.MethodPost, "/post-bkt", formCT, unknownAuth, validForm, "InvalidAccessKeyId"},
		{"put multipart object", http.MethodPut, "/post-bkt/key", formCT, "", validForm, "AccessDenied"},
		{"put multipart bucket", http.MethodPut, "/post-bkt", formCT, "", validForm, "AccessDenied"},
		{"form no credential", http.MethodPost, "/post-bkt", formCT, "", validForm, "AccessDenied"},
		{"form missing bucket", http.MethodPost, "/nosuchbkt", formCT, "", validForm, "AccessDenied"},
		{"form no key", http.MethodPost, "/post-bkt", formCT, "",
			"--XB\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\nx\r\n--XB--\r\n",
			"AccessDenied"},
		{"form unparseable", http.MethodPost, "/post-bkt", formCT, "", "--XB\r\ngarbage", "AccessDenied"},
		{"form empty body", http.MethodPost, "/post-bkt", formCT, "", "", "AccessDenied"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeCreds)
			code, body := rawRequest(t, tt.method, env.srv.URL+tt.path, "", tt.ctype, tt.auth, tt.body)

			assert.Equal(t, http.StatusForbidden, code, body)
			assert.Contains(t, body, tt.wantBody)
			assert.False(t, env.exists(t, "key"))
			assert.False(t, env.exists(t, "k"))
		})
	}
}

func TestPostObject_AuthenticatedBeforeAnythingElse(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		mutate   func(f map[string]string)
		wantBody string
	}{
		{"bad signature", func(f map[string]string) { setField(f, "x-amz-signature", "00") }, "SignatureDoesNotMatch"},
		{
			"unknown key",
			func(f map[string]string) {
				setField(f, "x-amz-credential", strings.Replace(f["X-Amz-Credential"], postAKID, "AKIAUNKNOWN", 1))
			},
			"InvalidAccessKeyId",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeCreds)
			p := env.presign(t, postKey, []any{[]any{"content-length-range", 1, 2}}, 5*time.Minute)
			tt.mutate(p.Values)
			p.Values["key"] = "other/key"

			for _, bucket := range []string{postBucket, "nosuchbkt"} {
				code, body := postForm(t, env.srv.URL+"/"+bucket, p.Values, []byte("far too large"))
				assert.Equal(t, http.StatusForbidden, code, body)
				assert.Contains(t, body, tt.wantBody)
				assert.NotContains(t, body, "Policy")
				assert.NotContains(t, body, "NoSuchBucket")
			}

			assert.False(t, env.exists(t, "other/key"))
		})
	}
}

func TestPostObject_VirtualHostedStyle(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		mode postMode
	}{
		{"default", modeDefault},
		{"validate", modeValidate},
		{"creds", modeCreds},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, tt.mode)
			p := env.presign(t, postKey, nil, 5*time.Minute)
			host := postBucket + ".localhost"

			code, body := postFormHost(t, env.srv.URL+"/", host, p.Values, []byte("hello"))
			require.Equal(t, http.StatusNoContent, code, body)
			assert.True(t, env.exists(t, postKey))

			bad := env.presign(t, "up/bad", nil, 5*time.Minute)
			setField(bad.Values, "x-amz-signature", "00")

			code, body = postFormHost(t, env.srv.URL+"/", host, bad.Values, []byte("hello"))
			if tt.mode == modeDefault {
				assert.Equal(t, http.StatusNoContent, code, body)

				return
			}

			assert.Equal(t, http.StatusForbidden, code, body)
			assert.Contains(t, body, "SignatureDoesNotMatch")
			assert.False(t, env.exists(t, "up/bad"))
		})
	}
}

func TestPostObject_FormCredentialWithSecretNeedsSignature(t *testing.T) {
	t.Parallel()

	cred := postAKID + "/20260101/us-east-1/s3/aws4_request"

	tests := []struct {
		fields   map[string]string
		name     string
		wantCode int
	}{
		{map[string]string{"key": "k", "x-amz-credential": cred}, "credential only", http.StatusForbidden},
		{map[string]string{"key": "k", "AWSAccessKeyId": postAKID}, "v2 key only", http.StatusForbidden},
		{map[string]string{
			"key": "k", "x-amz-credential": cred, "AWSAccessKeyId": postAKID,
		}, "credential and v2 key", http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeCreds)
			code, body := postForm(t, env.srv.URL+"/"+postBucket, tt.fields, []byte("x"))

			assert.Equal(t, tt.wantCode, code, body)
			assert.False(t, env.exists(t, "k"))
		})
	}
}

func TestPostObject_DeferredFormNotRedirectedBeforeAuth(t *testing.T) {
	t.Parallel()

	env := newPostEnv(t, modeCreds)

	cfg, err := awscfg.LoadDefaultConfig(t.Context(), awscfg.WithRegion("eu-west-1"),
		awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(postAKID, postSecret, "")))
	require.NoError(t, err)

	eu := sdk_s3.NewFromConfig(cfg, func(o *sdk_s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(env.srv.URL)
	})
	_, err = eu.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{
		Bucket: aws.String("eu-bkt"),
		CreateBucketConfiguration: &types.CreateBucketConfiguration{
			LocationConstraint: types.BucketLocationConstraintEuWest1,
		},
	})
	require.NoError(t, err)

	signed := env.presign(t, postKey, nil, 5*time.Minute)

	tests := []struct {
		fields   map[string]string
		name     string
		wantBody string
		wantCode int
	}{
		{map[string]string{"key": "k"}, "unauthenticated", "AccessDenied", http.StatusForbidden},
		{map[string]string{
			"key": "k", "x-amz-credential": "AKIAUNKNOWN/20260101/us-east-1/s3/aws4_request",
		}, "unknown key", "InvalidAccessKeyId", http.StatusForbidden},
		{signed.Values, "authenticated", "PermanentRedirect", http.StatusMovedPermanently},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, body := postForm(t, env.srv.URL+"/eu-bkt", tt.fields, []byte("x"))

			assert.Equal(t, tt.wantCode, code, body)
			assert.Contains(t, body, tt.wantBody)
		})
	}
}
