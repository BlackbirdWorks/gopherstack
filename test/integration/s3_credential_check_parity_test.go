package integration_test

import (
	"io"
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
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	iamsdk "github.com/aws/aws-sdk-go-v2/service/iam"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func startCredentialCheckServer(t *testing.T) string {
	t.Helper()

	bin, err := filepath.Abs(preBuiltLinuxBinary)
	require.NoError(t, err)

	if _, err = os.Stat(bin); err != nil {
		t.Skip("bin/gopherstack-linux missing; run `task build-linux`")
	}

	port := freePorts(t, 1)[0]
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = append(os.Environ(),
		"PORT="+strconv.Itoa(port),
		"DATA_DIR="+t.TempDir(),
		"GOPHERSTACK_S3_CREDENTIAL_CHECK=true",
		"GOPHERSTACK_S3_ACCESS_KEYS=AKIASEED:seedsecret",
	)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 30 * time.Second

	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
	})

	base := "http://127.0.0.1:" + strconv.Itoa(port)

	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()

	for {
		if _, gerr := httpGetBody(t.Context(), base+"/_gopherstack/health"); gerr == nil {
			break
		}

		select {
		case <-t.Context().Done():
			t.Fatalf("server did not become ready: %v", t.Context().Err())
		case <-tick.C:
		}
	}

	return base
}

func credS3Client(t *testing.T, base, key, secret string) *s3sdk.Client {
	t.Helper()

	cfg, err := config.LoadDefaultConfig(t.Context(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(key, secret, "")),
	)
	require.NoError(t, err)

	return s3sdk.NewFromConfig(cfg, func(o *s3sdk.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(base)
	})
}

func TestIntegration_S3_Parity_CredentialCheck(t *testing.T) {
	t.Parallel()

	base := startCredentialCheckServer(t)
	ctx := t.Context()

	_, err := credS3Client(t, base, "AKIASEED", "seedsecret").ListBuckets(ctx, &s3sdk.ListBucketsInput{})
	require.NoError(t, err)

	_, err = credS3Client(t, base, "AKIASEED", "wrongsecret").ListBuckets(ctx, &s3sdk.ListBucketsInput{})
	require.ErrorContains(t, err, "SignatureDoesNotMatch")

	other := credS3Client(t, base, "AKIAOTHER", "othersecret")
	_, err = other.ListBuckets(ctx, &s3sdk.ListBucketsInput{})
	require.ErrorContains(t, err, "InvalidAccessKeyId")

	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, base+"/_gopherstack/credentials",
		strings.NewReader(`{"accessKeyId":"AKIAOTHER","secretAccessKey":"othersecret"}`))
	require.NoError(t, rerr)
	req.Header.Set("Content-Type", "application/json")

	resp, derr := noKeepAliveClient().Do(req)
	require.NoError(t, derr)
	_, _ = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)

	_, err = other.ListBuckets(ctx, &s3sdk.ListBucketsInput{})
	require.NoError(t, err)

	cfg, cerr := config.LoadDefaultConfig(ctx,
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("AKIAOTHER", "othersecret", "")),
	)
	require.NoError(t, cerr)

	iamClient := iamsdk.NewFromConfig(cfg, func(o *iamsdk.Options) { o.BaseEndpoint = aws.String(base) })
	_, err = iamClient.CreateUser(ctx, &iamsdk.CreateUserInput{UserName: aws.String("cred-user")})
	require.NoError(t, err)

	key, err := iamClient.CreateAccessKey(ctx, &iamsdk.CreateAccessKeyInput{UserName: aws.String("cred-user")})
	require.NoError(t, err)

	akid, secret := aws.ToString(key.AccessKey.AccessKeyId), aws.ToString(key.AccessKey.SecretAccessKey)
	issued := credS3Client(t, base, akid, secret)
	_, err = issued.ListBuckets(ctx, &s3sdk.ListBucketsInput{})
	assert.NoError(t, err, "IAM-issued access key must count as accepted")
}
