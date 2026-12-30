package integration_test

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	iamsdk "github.com/aws/aws-sdk-go-v2/service/iam"
	lambdaclientsdk "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/testclient"
)

const urlSigV4PolicyDoc = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
	`"Action":["lambda:InvokeFunctionUrl","lambda:InvokeFunction"],"Resource":"*"}]}`

func urlSigV4Zip(t *testing.T) []byte {
	t.Helper()

	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)
	f, err := zw.Create("index.py")
	require.NoError(t, err)

	_, err = f.Write([]byte("def handler(event, context):\n    return {'statusCode': 200, 'body': event['rawPath']}\n"))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	return buf.Bytes()
}

func urlSigV4Do(
	t *testing.T, host, method, path, accessKey, secret string, singleEncode bool,
) (int, string, string) {
	t.Helper()

	signed, err := http.NewRequestWithContext(t.Context(), method, "https://"+host+path, nil)
	require.NoError(t, err)

	sum := sha256.Sum256(nil)
	require.NoError(t, v4.NewSigner().SignHTTP(
		t.Context(), aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secret}, signed,
		hex.EncodeToString(sum[:]), "lambda", "us-east-1", time.Now(),
		func(o *v4.SignerOptions) { o.DisableURIPathEscaping = singleEncode },
	))

	req, err := http.NewRequestWithContext(t.Context(), method, endpoint+path, nil)
	require.NoError(t, err)

	req.Host = host
	req.Header = signed.Header.Clone()

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, resp.Header.Get("X-Amzn-Errortype"), string(body)
}

func TestIntegration_Lambda_FunctionURL_SigV4(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	iamClient := createIAMClient(t)
	lambdaClient := createLambdaClient(t)
	suffix := uuid.NewString()[:8]
	userName, fnName, roleName := "edge-"+suffix, "echo-"+suffix, "fn-role-"+suffix

	role, err := iamClient.CreateRole(ctx, &iamsdk.CreateRoleInput{
		RoleName: aws.String(roleName),
		AssumeRolePolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
			`"Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`),
	})
	require.NoError(t, err)

	_, err = iamClient.CreateUser(ctx, &iamsdk.CreateUserInput{UserName: aws.String(userName)})
	require.NoError(t, err)

	_, err = iamClient.PutUserPolicy(ctx, &iamsdk.PutUserPolicyInput{
		UserName: aws.String(userName), PolicyName: aws.String("invoke"),
		PolicyDocument: aws.String(urlSigV4PolicyDoc),
	})
	require.NoError(t, err)

	key, err := iamClient.CreateAccessKey(ctx, &iamsdk.CreateAccessKeyInput{UserName: aws.String(userName)})
	require.NoError(t, err)

	_, err = lambdaClient.CreateFunction(ctx, &lambdaclientsdk.CreateFunctionInput{
		FunctionName: aws.String(fnName), Runtime: lambdatypes.RuntimePython312, Handler: aws.String("index.handler"),
		Role: role.Role.Arn, Code: &lambdatypes.FunctionCode{ZipFile: urlSigV4Zip(t)},
	})
	require.NoError(t, err)

	urlCfg, err := lambdaClient.CreateFunctionUrlConfig(ctx, &lambdaclientsdk.CreateFunctionUrlConfigInput{
		FunctionName: aws.String(fnName), AuthType: lambdatypes.FunctionUrlAuthTypeAwsIam,
	})
	require.NoError(t, err)

	parsed, err := url.Parse(aws.ToString(urlCfg.FunctionUrl))
	require.NoError(t, err)

	host := parsed.Host
	userKey, userSecret := aws.ToString(key.AccessKey.AccessKeyId), aws.ToString(key.AccessKey.SecretAccessKey)

	const (
		escaped = "/api/v1/users/a%40b.c"
		unknown = "AKIADOESNOTEXIST0000"
	)

	tests := []struct {
		name   string
		method string
		path   string
		key    string
		secret string
		single bool
		denied bool
	}{
		{name: "iam user escaped path", method: http.MethodDelete, path: escaped, key: userKey, secret: userSecret},
		{
			name: "iam user raw path", method: http.MethodGet, path: "/api/v1/users/a@b.c",
			key: userKey, secret: userSecret,
		},
		{name: "iam user plain path", method: http.MethodGet, path: "/api/v1/users", key: userKey, secret: userSecret},
		{name: "default credential escaped", method: http.MethodDelete, path: escaped, key: "test", secret: "test"},
		{name: "unknown key refused", method: http.MethodGet, path: "/x", key: unknown, secret: "test", denied: true},
		{name: "wrong secret refused", method: http.MethodGet, path: "/x", key: userKey, secret: "test", denied: true},
		{
			name: "single encoded refused", method: http.MethodDelete, path: escaped,
			key: "test", secret: "test", single: true, denied: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, errType, body := urlSigV4Do(t, host, tt.method, tt.path, tt.key, tt.secret, tt.single)

			if tt.denied {
				assert.Equal(t, http.StatusForbidden, status)
				assert.Equal(t, "AccessDeniedException", errType)
				assert.Contains(t, body, "Forbidden")

				return
			}

			assert.NotEqual(t, http.StatusForbidden, status, body)
		})
	}
}
