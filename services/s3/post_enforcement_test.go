package s3_test

import (
	"bytes"
	"encoding/base64"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk_s3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/credcheck"
	"github.com/blackbirdworks/gopherstack/pkgs/httpclient"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/s3"
)

const (
	postBucket = "post-bkt"
	postKey    = "up/ok"
	postAKID   = "AKIAPOSTTEST"
	postSecret = "post-secret"
)

type postMode int

const (
	modeDefault postMode = iota
	modeValidate
	modeCreds
)

type postEnv struct {
	srv     *httptest.Server
	client  *sdk_s3.Client
	handler *s3.S3Handler
}

func newPostEnv(t *testing.T, mode postMode) *postEnv {
	t.Helper()

	handler, _ := newTestHandler(t)
	handler.Endpoint = "localhost"

	switch mode {
	case modeValidate:
		handler.WithPresignValidation(postSecret)
	case modeCreds:
		handler.SetCredentialStore(credcheck.New(true, map[string]string{postAKID: postSecret}))
	case modeDefault:
	}

	e := echo.New()
	registry := service.NewRegistry()
	require.NoError(t, registry.Register(handler))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	c := credClient(t, srv.URL, postAKID, postSecret)
	_, err := c.CreateBucket(t.Context(), &sdk_s3.CreateBucketInput{Bucket: aws.String(postBucket)})
	require.NoError(t, err)

	return &postEnv{srv: srv, client: c, handler: handler}
}

func (e *postEnv) presign(t *testing.T, key string, conds []any, expires time.Duration) *sdk_s3.PresignedPostRequest {
	t.Helper()

	out, err := sdk_s3.NewPresignClient(e.client).PresignPostObject(t.Context(),
		&sdk_s3.PutObjectInput{Bucket: aws.String(postBucket), Key: aws.String(key)},
		func(o *sdk_s3.PresignPostOptions) {
			o.Conditions = conds
			o.Expires = expires
		})
	require.NoError(t, err)

	return out
}

func postForm(t *testing.T, url string, fields map[string]string, file []byte) (int, string) {
	t.Helper()

	return postFormHost(t, url, "", fields, file)
}

func postFormHost(t *testing.T, url, host string, fields map[string]string, file []byte) (int, string) {
	t.Helper()

	buf := &bytes.Buffer{}
	mw := multipart.NewWriter(buf)

	for k, v := range fields {
		require.NoError(t, mw.WriteField(k, v))
	}

	part, err := mw.CreateFormFile("file", "f.bin")
	require.NoError(t, err)
	_, err = part.Write(file)
	require.NoError(t, err)
	require.NoError(t, mw.Close())

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, buf)
	require.NoError(t, err)
	req.Header.Set("Content-Type", mw.FormDataContentType())

	if host != "" {
		req.Host = host
	}

	resp, err := httpclient.New(10 * time.Second).Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(body)
}

func (e *postEnv) exists(t *testing.T, key string) bool {
	t.Helper()

	_, err := e.client.HeadObject(t.Context(), &sdk_s3.HeadObjectInput{
		Bucket: aws.String(postBucket), Key: aws.String(key),
	})

	return err == nil
}

func TestPostObject_SDKPresignedAccepted(t *testing.T) {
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
			p := env.presign(t, postKey, []any{
				[]any{"content-length-range", 1, 10},
				[]any{"starts-with", "$Content-Type", "image/"},
			}, 5*time.Minute)

			fields := p.Values
			fields["Content-Type"] = "image/jpeg"

			code, body := postForm(t, p.URL, fields, []byte("hello"))
			require.Equal(t, http.StatusNoContent, code, body)
			assert.True(t, env.exists(t, postKey))
		})
	}
}

func TestPostObject_PolicyConditions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate   func(f map[string]string)
		name     string
		file     string
		wantBody string
		conds    []any
		expires  time.Duration
		advance  time.Duration
		wantCode int
	}{
		{
			name: "too large", conds: []any{[]any{"content-length-range", 1, 10}}, file: strings.Repeat("a", 100),
			wantCode: http.StatusBadRequest, wantBody: "EntityTooLarge",
		},
		{
			name: "too small", conds: []any{[]any{"content-length-range", 5, 10}}, file: "a",
			wantCode: http.StatusBadRequest, wantBody: "EntityTooSmall",
		},
		{
			name: "content type eq", conds: []any{map[string]string{"Content-Type": "image/jpeg"}},
			mutate:   func(f map[string]string) { f["Content-Type"] = "text/html" },
			wantCode: http.StatusForbidden, wantBody: "Invalid according to Policy: Policy Condition failed",
		},
		{
			name: "key mismatch", mutate: func(f map[string]string) { f["key"] = "other/evil" },
			wantCode: http.StatusForbidden, wantBody: "Policy Condition failed",
		},
		{
			name: "starts with", conds: []any{[]any{"starts-with", "$Content-Type", "image/"}},
			mutate:   func(f map[string]string) { f["Content-Type"] = "text/html" },
			wantCode: http.StatusForbidden, wantBody: "Policy Condition failed",
		},
		{
			name: "expired", advance: time.Hour, wantCode: http.StatusForbidden,
			wantBody: "Invalid according to Policy: Policy expired.",
		},
		{
			name: "extra field", mutate: func(f map[string]string) { f["x-amz-meta-sneaky"] = "1" },
			wantCode: http.StatusForbidden, wantBody: "Extra input fields: x-amz-meta-sneaky",
		},
		{
			name: "ignored field ok", mutate: func(f map[string]string) { f["x-ignore-note"] = "1" },
			wantCode: http.StatusNoContent,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeDefault)
			expires := tt.expires
			if expires == 0 {
				expires = 5 * time.Minute
			}

			p := env.presign(t, postKey, tt.conds, expires)
			fields := p.Values

			if tt.mutate != nil {
				tt.mutate(fields)
			}

			if tt.advance > 0 {
				env.handler.SetClock(func() time.Time { return time.Now().Add(tt.advance) })
			}

			file := tt.file
			if file == "" {
				file = "hello"
			}

			code, body := postForm(t, p.URL, fields, []byte(file))
			assert.Equal(t, tt.wantCode, code, body)
			assert.Contains(t, body, tt.wantBody)
			assert.Equal(t, tt.wantCode == http.StatusNoContent, env.exists(t, postKey) || env.exists(t, "other/evil"))
		})
	}
}

func TestPostObject_SignatureValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate     func(f map[string]string)
		name       string
		wantBody   string
		mode       postMode
		wantCode   int
		wantStored bool
	}{
		{
			name: "unsigned validate", mode: modeValidate,
			mutate:   func(f map[string]string) { clearAuth(f) },
			wantCode: http.StatusForbidden, wantBody: "AccessDenied",
		},
		{
			name: "unsigned default", mode: modeDefault,
			mutate:   func(f map[string]string) { clearAuth(f) },
			wantCode: http.StatusNoContent, wantStored: true,
		},
		{
			name: "bad signature validate", mode: modeValidate,
			mutate:   func(f map[string]string) { setField(f, "x-amz-signature", "00") },
			wantCode: http.StatusForbidden, wantBody: "SignatureDoesNotMatch",
		},
		{
			name: "garbage policy validate", mode: modeValidate,
			mutate: func(f map[string]string) {
				setField(f, "policy", base64.StdEncoding.EncodeToString([]byte("{}")))
				setField(f, "x-amz-signature", "00")
			},
			wantCode: http.StatusForbidden, wantBody: "SignatureDoesNotMatch",
		},
		{
			name: "unsigned creds", mode: modeCreds,
			mutate:   func(f map[string]string) { clearAuth(f) },
			wantCode: http.StatusForbidden, wantBody: "AccessDenied",
		},
		{
			name: "unknown key creds", mode: modeCreds,
			mutate: func(f map[string]string) {
				setField(f, "x-amz-credential", strings.Replace(f["X-Amz-Credential"], postAKID, "AKIAUNKNOWN", 1))
			},
			wantCode: http.StatusForbidden, wantBody: "InvalidAccessKeyId",
		},
		{
			name: "bad signature creds", mode: modeCreds,
			mutate:   func(f map[string]string) { setField(f, "x-amz-signature", "00") },
			wantCode: http.StatusForbidden, wantBody: "SignatureDoesNotMatch",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, tt.mode)
			p := env.presign(t, postKey, nil, 5*time.Minute)
			fields := p.Values
			tt.mutate(fields)

			code, body := postForm(t, p.URL, fields, []byte("hello"))
			assert.Equal(t, tt.wantCode, code, body)
			assert.Contains(t, body, tt.wantBody)
			assert.Equal(t, tt.wantStored, env.exists(t, postKey))
		})
	}
}

func setField(f map[string]string, name, val string) {
	for k := range f {
		if strings.EqualFold(k, name) {
			f[k] = val

			return
		}
	}

	f[name] = val
}

func clearAuth(f map[string]string) {
	for _, k := range []string{"x-amz-signature", "x-amz-credential", "x-amz-algorithm", "x-amz-date", "policy"} {
		for name := range f {
			if strings.EqualFold(name, k) {
				delete(f, name)
			}
		}
	}
}

func TestPostObject_PublicWritableBucketAcceptsUnsigned(t *testing.T) {
	t.Parallel()

	env := newPostEnv(t, modeValidate)
	_, err := env.client.PutBucketAcl(t.Context(), &sdk_s3.PutBucketAclInput{
		Bucket: aws.String(postBucket), ACL: types.BucketCannedACLPublicReadWrite,
	})
	require.NoError(t, err)

	code, body := postForm(t, env.srv.URL+"/"+postBucket, map[string]string{"key": "anon"}, []byte("x"))
	assert.Equal(t, http.StatusNoContent, code, body)
	assert.True(t, env.exists(t, "anon"))
}

func putObjectPolicy(t *testing.T, env *postEnv, effect, principal, cond string) {
	t.Helper()

	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Principal":` + principal +
		`,"Action":"s3:PutObject","Resource":"arn:aws:s3:::` + postBucket + `/*","Condition":` + cond + `}]}`
	_, err := env.client.PutBucketPolicy(t.Context(), &sdk_s3.PutBucketPolicyInput{
		Bucket: aws.String(postBucket), Policy: aws.String(policy),
	})
	require.NoError(t, err)
}

func TestPostObject_FormCannotForgeServerKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		field    string
		value    string
		cond     string
		wantCode int
	}{
		{"tls version", "tlsversion", "1.3", `{"StringEquals":{"s3:TlsVersion":"1.3"}}`, http.StatusForbidden},
		{"auth type", "authtype", "POST", `{"StringEquals":{"s3:authtype":"POST"}}`, http.StatusForbidden},
		{"signature version", "signatureversion", "AWS4-HMAC-SHA256",
			`{"StringEquals":{"s3:signatureversion":"AWS4-HMAC-SHA256"}}`, http.StatusForbidden},
		{"existing tag", "ExistingObjectTag/env", "dev",
			`{"StringEquals":{"s3:ExistingObjectTag/env":"dev"}}`, http.StatusForbidden},
		{"request tag", "RequestObjectTag/env", "dev",
			`{"StringEquals":{"s3:RequestObjectTag/env":"dev"}}`, http.StatusForbidden},
		{"x-amz-acl", "x-amz-acl", "private", `{"StringEquals":{"s3:x-amz-acl":"private"}}`, http.StatusNoContent},
		{"storage class", "x-amz-storage-class", "STANDARD_IA",
			`{"StringEquals":{"s3:x-amz-storage-class":"STANDARD_IA"}}`, http.StatusNoContent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeValidate)
			putObjectPolicy(t, env, "Allow", `"*"`, tt.cond)

			code, body := postForm(t, env.srv.URL+"/"+postBucket,
				map[string]string{"key": "anon", tt.field: tt.value}, []byte("x"))
			assert.Equal(t, tt.wantCode, code, body)
			assert.Equal(t, tt.wantCode == http.StatusNoContent, env.exists(t, "anon"))
		})
	}
}

func TestPostObject_SignedFormConditionKeys(t *testing.T) {
	t.Parallel()

	tagCond := `{"StringNotEquals":{"s3:RequestObjectTag/env":"dev"}}`

	tests := []struct {
		name     string
		cond     string
		tagging  string
		wantCode int
	}{
		{
			"signature version",
			`{"StringNotEquals":{"s3:signatureversion":"AWS4-HMAC-SHA256"}}`,
			"",
			http.StatusNoContent,
		},
		{"auth type", `{"StringNotEquals":{"s3:authtype":"POST"}}`, "", http.StatusNoContent},
		{"form tag matches", tagCond, "env=dev", http.StatusNoContent},
		{"form tag differs", tagCond, "env=prod", http.StatusForbidden},
		{"no tag", tagCond, "", http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newPostEnv(t, modeValidate)
			putObjectPolicy(t, env, "Deny", `"*"`, tt.cond)

			p := env.presign(t, postKey, []any{[]any{"starts-with", "$x-amz-tagging", ""}}, 5*time.Minute)
			if tt.tagging != "" {
				p.Values["x-amz-tagging"] = tt.tagging
			}

			code, body := postForm(t, p.URL, p.Values, []byte("hello"))
			assert.Equal(t, tt.wantCode, code, body)
			assert.Equal(t, tt.wantCode == http.StatusNoContent, env.exists(t, postKey))
		})
	}
}
