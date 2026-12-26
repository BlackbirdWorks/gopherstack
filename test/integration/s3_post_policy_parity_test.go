package integration_test

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/httpclient"
)

const s3StartupTimeout = 60 * time.Second

func startS3Server(t *testing.T, env ...string) string {
	t.Helper()

	bin, err := filepath.Abs(preBuiltLinuxBinary)
	require.NoError(t, err)

	if _, err = os.Stat(bin); err != nil {
		t.Skip("bin/gopherstack-linux missing; run `task build-linux`")
	}

	port := freePorts(t, 1)[0]
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = append(append(os.Environ(), "PORT="+strconv.Itoa(port), "DATA_DIR="+t.TempDir()), env...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 30 * time.Second

	require.NoError(t, cmd.Start())

	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()

		close(done)
	}()

	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		<-done
	})

	startCtx, cancel := context.WithTimeout(t.Context(), s3StartupTimeout)
	defer cancel()

	base := "http://127.0.0.1:" + strconv.Itoa(port)
	tick := time.NewTicker(100 * time.Millisecond)

	defer tick.Stop()

	for {
		if _, gerr := httpGetBody(startCtx, base+"/_gopherstack/health"); gerr == nil {
			return base
		}

		select {
		case <-done:
			t.Fatalf("server exited before becoming ready")
		case <-startCtx.Done():
			t.Fatalf("server did not become ready: %v", startCtx.Err())
		case <-tick.C:
		}
	}
}

func postMultipart(t *testing.T, url string, fields map[string]string, file []byte) (int, string) {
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

	resp, err := httpclient.New(15 * time.Second).Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(body)
}

func TestIntegration_S3_Parity_PostPolicy(t *testing.T) {
	t.Parallel()

	modes := []struct {
		name string
		env  []string
	}{
		{"default", nil},
		{"validate", []string{"GOPHERSTACK_S3_VALIDATE_SIGNATURES=true"}},
		{"creds", []string{"GOPHERSTACK_S3_CREDENTIAL_CHECK=true", "GOPHERSTACK_S3_ACCESS_KEYS=AKIASEED:seedsecret"}},
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()

			base := startS3Server(t, m.env...)
			key, secret := "test", "test"
			if m.name == "creds" {
				key, secret = "AKIASEED", "seedsecret"
			}

			c := credS3Client(t, base, key, secret)
			ctx := t.Context()
			_, err := c.CreateBucket(ctx, &s3sdk.CreateBucketInput{Bucket: aws.String("postpol")})
			require.NoError(t, err)

			presign := func(k string, conds []any) map[string]string {
				out, perr := s3sdk.NewPresignClient(c).PresignPostObject(ctx,
					&s3sdk.PutObjectInput{Bucket: aws.String("postpol"), Key: aws.String(k)},
					func(o *s3sdk.PresignPostOptions) { o.Conditions = conds })
				require.NoError(t, perr)

				return out.Values
			}
			url := base + "/postpol"

			ok := presign("up/ok", []any{[]any{"content-length-range", 1, 10}})
			code, body := postMultipart(t, url, ok, []byte("hello"))
			require.Equal(t, http.StatusNoContent, code, body)

			_, err = c.HeadObject(ctx, &s3sdk.HeadObjectInput{Bucket: aws.String("postpol"), Key: aws.String("up/ok")})
			require.NoError(t, err)

			big := presign("up/big", []any{[]any{"content-length-range", 1, 10}})
			code, body = postMultipart(t, url, big, []byte(strings.Repeat("a", 100)))
			assert.Equal(t, http.StatusBadRequest, code)
			assert.Contains(t, body, "EntityTooLarge")

			ct := presign("up/ct", []any{map[string]string{"Content-Type": "image/jpeg"}})
			ct["Content-Type"] = "text/html"
			code, body = postMultipart(t, url, ct, []byte("x"))
			assert.Equal(t, http.StatusForbidden, code)
			assert.Contains(t, body, "Policy Condition failed")

			wrongKey := presign("up/signed", nil)
			wrongKey["key"] = "up/other"
			code, _ = postMultipart(t, url, wrongKey, []byte("x"))
			assert.Equal(t, http.StatusForbidden, code)

			code, _ = postMultipart(t, url, map[string]string{"key": "up/anon"}, []byte("x"))
			if m.name == "default" {
				assert.Equal(t, http.StatusNoContent, code)
			} else {
				assert.Equal(t, http.StatusForbidden, code)
			}
		})
	}
}

func TestIntegration_S3_Parity_BucketPolicyConditions(t *testing.T) {
	t.Parallel()

	base := startS3Server(t)
	c := credS3Client(t, base, "test", "test")
	ctx := t.Context()

	_, err := c.CreateBucket(ctx, &s3sdk.CreateBucketInput{Bucket: aws.String("polcond")})
	require.NoError(t, err)

	_, err = c.PutPublicAccessBlock(ctx, &s3sdk.PutPublicAccessBlockInput{
		Bucket: aws.String("polcond"),
		PublicAccessBlockConfiguration: &types.PublicAccessBlockConfiguration{
			BlockPublicAcls: aws.Bool(true), IgnorePublicAcls: aws.Bool(true),
			BlockPublicPolicy: aws.Bool(true), RestrictPublicBuckets: aws.Bool(true),
		},
	})
	require.NoError(t, err)

	_, err = c.PutObject(ctx, &s3sdk.PutObjectInput{
		Bucket: aws.String("polcond"), Key: aws.String("k"), Body: strings.NewReader("hi"),
	})
	require.NoError(t, err)

	policy := func(cond string) *s3sdk.PutBucketPolicyInput {
		return &s3sdk.PutBucketPolicyInput{Bucket: aws.String("polcond"), Policy: aws.String(
			`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject",` +
				`"Resource":"arn:aws:s3:::polcond/*","Condition":` + cond + `}]}`)}
	}

	_, err = c.PutBucketPolicy(ctx, policy(`{"Bool":{"aws:SecureTransport":"false"}}`))
	require.NoError(t, err)

	_, err = c.GetObject(ctx, &s3sdk.GetObjectInput{Bucket: aws.String("polcond"), Key: aws.String("k")})
	require.Error(t, err)
	assert.Equal(t, "AccessDenied", awsErrorCode(err))

	_, err = c.PutBucketPolicy(ctx, policy(`{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`))
	require.NoError(t, err)

	_, err = c.GetObject(ctx, &s3sdk.GetObjectInput{Bucket: aws.String("polcond"), Key: aws.String("k")})
	require.NoError(t, err)
}
