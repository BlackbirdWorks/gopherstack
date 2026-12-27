package integration_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/base64"
	"log/slog"
	"net/http/httptest"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	cloudwatchlogssdk "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	lambdaclientsdk "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/google/uuid"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc/portalloctest"
	"github.com/blackbirdworks/gopherstack/pkgs/sdktest"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cwlogspkg "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	lambdapkg "github.com/blackbirdworks/gopherstack/services/lambda"
)

const chattyBootstrap = `#!/bin/sh
echo "INIT-STDOUT-marker"
echo "INIT-STDERR-marker" >&2
while true; do
  curl -sS -D /tmp/h -o /tmp/ev "http://$AWS_LAMBDA_RUNTIME_API/2018-06-01/runtime/invocation/next"
  ID=$(grep -i '^lambda-runtime-aws-request-id' /tmp/h | cut -d' ' -f2 | tr -d '\r')
  echo "INVOKE-STDOUT-marker"
  echo "INVOKE-STDERR-marker" >&2
  curl -sS -X POST "http://$AWS_LAMBDA_RUNTIME_API/2018-06-01/runtime/invocation/$ID/response" -d '"ok-payload"'
done
`

const initFailBootstrap = `#!/bin/sh
echo '{"level":"error","msg":"INITFAIL-STDOUT-marker"}'
echo '{"level":"error","msg":"INITFAIL-STDERR-marker"}' >&2
exit 1
`

type functionLogsStack struct {
	lambda *lambdaclientsdk.Client
	logs   *cloudwatchlogssdk.Client
}

func newFunctionLogsStack(t *testing.T) functionLogsStack {
	t.Helper()

	dc, err := container.NewRuntime(container.Config{
		Logger: slog.Default(), PoolSize: lambdaContainerPoolSize, IdleTimeout: lambdaContainerIdleTimeout,
	})
	if err != nil {
		t.Skipf("container runtime unavailable: %v", err)
	}

	t.Cleanup(func() { _ = dc.Close() })

	cwBackend := cwlogspkg.NewInMemoryBackend()

	settings := lambdapkg.DefaultSettings()
	settings.CodeDelivery = lambdapkg.CodeDeliveryCopy

	backend := lambdapkg.NewInMemoryBackend(dc, portalloctest.New(t, 10), settings, "000000000000", "us-east-1")
	t.Cleanup(func() { backend.Close(context.Background()) })
	backend.SetCWLogsBackend(&inProcessCWLogsAdapter{backend: cwBackend})

	lambdaHandler := lambdapkg.NewHandler(backend)
	lambdaHandler.AccountID = "000000000000"
	lambdaHandler.DefaultRegion = "us-east-1"

	e := echo.New()
	e.Pre(logger.EchoMiddleware(slog.Default()))

	registry := service.NewRegistry()
	require.NoError(t, registry.Register(lambdaHandler))
	require.NoError(t, registry.Register(cwlogspkg.NewHandler(cwBackend)))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	server := httptest.NewServer(e)
	t.Cleanup(server.Close)

	cfg, err := config.LoadDefaultConfig(t.Context(), config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")))
	require.NoError(t, err)

	return functionLogsStack{
		lambda: lambdaclientsdk.NewFromConfig(cfg, func(o *lambdaclientsdk.Options) {
			o.BaseEndpoint = aws.String(server.URL)
			o.HTTPClient = sdktest.PlainBodyHTTPClient()
		}),
		logs: cloudwatchlogssdk.NewFromConfig(cfg, func(o *cloudwatchlogssdk.Options) {
			o.BaseEndpoint = aws.String(server.URL)
		}),
	}
}

func bootstrapZipBytes(t *testing.T, script string) []byte {
	t.Helper()

	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)
	hdr := &zip.FileHeader{Name: "bootstrap", Method: zip.Deflate}
	hdr.SetMode(0o755)

	w, err := zw.CreateHeader(hdr)
	require.NoError(t, err)

	_, err = w.Write([]byte(script))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	return buf.Bytes()
}

func (s functionLogsStack) createFunction(
	t *testing.T, script string, arch lambdatypes.Architecture,
) string {
	t.Helper()

	name := "fn-logs-" + uuid.NewString()[:8]

	_, err := s.lambda.CreateFunction(t.Context(), &lambdaclientsdk.CreateFunctionInput{
		FunctionName:  aws.String(name),
		Role:          aws.String("arn:aws:iam::000000000000:role/lambda-test"),
		Runtime:       lambdatypes.RuntimeProvidedal2023,
		Handler:       aws.String("bootstrap"),
		Architectures: []lambdatypes.Architecture{arch},
		Timeout:       aws.Int32(30),
		Code:          &lambdatypes.FunctionCode{ZipFile: bootstrapZipBytes(t, script)},
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = s.lambda.DeleteFunction(ctx, &lambdaclientsdk.DeleteFunctionInput{FunctionName: aws.String(name)})
	})

	return name
}

func (s functionLogsStack) logMessages(t *testing.T, fn string) []string {
	t.Helper()

	var msgs []string

	require.Eventually(t, func() bool {
		out, err := s.logs.FilterLogEvents(t.Context(), &cloudwatchlogssdk.FilterLogEventsInput{
			LogGroupName: aws.String("/aws/lambda/" + fn),
		})
		if err != nil {
			return false
		}

		msgs = msgs[:0]
		for _, ev := range out.Events {
			msgs = append(msgs, aws.ToString(ev.Message))
		}

		return strings.Contains(strings.Join(msgs, "\n"), "REPORT RequestId: ")
	}, lambdaInvokeTimeout, 100*time.Millisecond)

	return msgs
}

func requestIDsIn(msgs []string, prefix string) []string {
	var ids []string

	for _, m := range msgs {
		if rest, ok := strings.CutPrefix(m, prefix); ok {
			id, _, _ := strings.Cut(rest, "\t")
			id, _, _ = strings.Cut(id, " ")
			ids = append(ids, id)
		}
	}

	return ids
}

func TestLambdaIntegration_FunctionOutputReachesCloudWatchAndLogResult(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		script     string
		wantNoLog  string
		wantLog    []string
		wantTailIn []string
		initFails  bool
	}{
		{
			name:   "healthy function",
			script: chattyBootstrap,
			wantLog: []string{
				"INIT-STDOUT-marker", "INIT-STDERR-marker", "INVOKE-STDOUT-marker", "INVOKE-STDERR-marker",
			},
			wantNoLog:  "ok-payload",
			wantTailIn: []string{"INVOKE-STDOUT-marker", "INVOKE-STDERR-marker"},
		},
		{
			name:       "exits during init",
			script:     initFailBootstrap,
			wantLog:    []string{"INITFAIL-STDOUT-marker", "INITFAIL-STDERR-marker", "Runtime.ExitError"},
			initFails:  true,
			wantTailIn: []string{"INITFAIL-STDOUT-marker", "INITFAIL-STDERR-marker"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stack := newFunctionLogsStack(t)
			fn := stack.createFunction(t, tt.script, nativeArchitecture())

			ctx, cancel := context.WithTimeout(t.Context(), lambdaInvokeTimeout)
			defer cancel()

			out, err := stack.lambda.Invoke(ctx, &lambdaclientsdk.InvokeInput{
				FunctionName: aws.String(fn), LogType: lambdatypes.LogTypeTail, Payload: []byte(`{}`),
			})
			require.NoError(t, err)

			tailRaw, err := base64.StdEncoding.DecodeString(aws.ToString(out.LogResult))
			require.NoError(t, err)

			tail := string(tailRaw)
			for _, want := range tt.wantTailIn {
				assert.Contains(t, tail, want, "LogResult")
			}

			msgs := stack.logMessages(t, fn)
			joined := strings.Join(msgs, "\n")

			for _, want := range tt.wantLog {
				assert.Contains(t, joined, want, "CloudWatch Logs")
			}

			if tt.wantNoLog != "" {
				assert.NotContains(t, joined, tt.wantNoLog)
				assert.NotContains(t, tail, tt.wantNoLog)
			}

			starts := requestIDsIn(msgs, "START RequestId: ")
			require.Len(t, starts, 1)
			assert.Equal(t, starts, requestIDsIn(msgs, "END RequestId: "))
			assert.Equal(t, starts, requestIDsIn(msgs, "REPORT RequestId: "))
			assert.Contains(t, tail, "START RequestId: "+starts[0])
			assert.Contains(t, tail, "REPORT RequestId: "+starts[0])

			if tt.initFails {
				assert.Contains(t, string(out.Payload), starts[0], "Runtime.ExitError carries the logged RequestId")
			}
		})
	}
}

// nativeArchitecture is the Lambda architecture matching the host.
func nativeArchitecture() lambdatypes.Architecture {
	if runtime.GOARCH == "arm64" {
		return lambdatypes.ArchitectureArm64
	}

	return lambdatypes.ArchitectureX8664
}

// foreignArchitecture is a Lambda architecture the host cannot run natively.
func foreignArchitecture() (lambdatypes.Architecture, string) {
	if runtime.GOARCH == "arm64" {
		return lambdatypes.ArchitectureX8664, "linux/amd64"
	}

	return lambdatypes.ArchitectureArm64, "linux/arm64"
}

func TestLambdaIntegration_ForeignArchitectureNamesArchitecture(t *testing.T) {
	t.Parallel()

	arch, platform := foreignArchitecture()

	probe, _ := exec.CommandContext(t.Context(), "docker", "run", "--rm", "--platform", platform,
		"--entrypoint", "/bin/true", "public.ecr.aws/lambda/provided:al2023").CombinedOutput()
	if !strings.Contains(string(probe), "exec format error") {
		t.Skipf("host can run %s containers (or Docker is unavailable): %s", platform, probe)
	}

	stack := newFunctionLogsStack(t)
	fn := stack.createFunction(t, chattyBootstrap, arch)

	ctx, cancel := context.WithTimeout(t.Context(), lambdaInvokeTimeout)
	defer cancel()

	_, err := stack.lambda.Invoke(ctx, &lambdaclientsdk.InvokeInput{
		FunctionName: aws.String(fn), Payload: []byte(`{}`),
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "architecture "+string(arch))
	assert.Contains(t, err.Error(), "("+platform+") cannot run on this host")
}
