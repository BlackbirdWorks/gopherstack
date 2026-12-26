package integration_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc/portalloctest"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	lambdapkg "github.com/blackbirdworks/gopherstack/services/lambda"
)

const copyBootstrap = `#!/bin/sh
while true; do
  curl -sS -D /tmp/h -o /tmp/ev "http://$AWS_LAMBDA_RUNTIME_API/2018-06-01/runtime/invocation/next"
  ID=$(grep -i '^lambda-runtime-aws-request-id' /tmp/h | cut -d' ' -f2 | tr -d '\r')
  curl -sS -X POST "http://$AWS_LAMBDA_RUNTIME_API/2018-06-01/runtime/invocation/$ID/response" -d '{"delivery":"copy"}'
done
`

func executableBootstrapZip(t *testing.T) string {
	t.Helper()

	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)

	hdr := &zip.FileHeader{Name: "bootstrap", Method: zip.Deflate}
	hdr.SetMode(0o755)

	w, err := zw.CreateHeader(hdr)
	require.NoError(t, err)

	_, err = w.Write([]byte(copyBootstrap))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	return base64.StdEncoding.EncodeToString(buf.Bytes())
}

func TestLambdaIntegration_ZipCodeCopiedIntoContainer(t *testing.T) {
	t.Parallel()

	dc, err := container.NewRuntime(container.Config{
		Logger:      slog.Default(),
		PoolSize:    lambdaContainerPoolSize,
		IdleTimeout: lambdaContainerIdleTimeout,
	})
	if err != nil {
		t.Skipf("container runtime unavailable: %v", err)
	}

	t.Cleanup(func() { _ = dc.Close() })

	settings := lambdapkg.DefaultSettings()
	settings.CodeDelivery = lambdapkg.CodeDeliveryCopy

	backend := lambdapkg.NewInMemoryBackend(dc, portalloctest.New(t, 10), settings, "000000000000", "us-east-1")
	handler := lambdapkg.NewHandler(backend)
	handler.AccountID = "000000000000"
	handler.DefaultRegion = "us-east-1"

	e := echo.New()
	e.Pre(logger.EchoMiddleware(slog.Default()))

	registry := service.NewRegistry()
	require.NoError(t, registry.Register(handler))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	server := httptest.NewServer(e)
	t.Cleanup(server.Close)

	ctx := t.Context()

	body, err := json.Marshal(map[string]any{
		"FunctionName": "copy-fn",
		"PackageType":  "Zip",
		"Runtime":      "provided.al2023",
		"Handler":      "bootstrap",
		"Code":         map[string]string{"ZipFile": executableBootstrapZip(t)},
		"Role":         "arn:aws:iam::000000000000:role/lambda-test",
		"Timeout":      30,
	}, jsonx.V1())
	require.NoError(t, err)

	createResp, err := doLambdaRequest(ctx, http.MethodPost, server.URL+"/2015-03-31/functions",
		"application/json", bytes.NewReader(body))
	require.NoError(t, err)

	defer createResp.Body.Close()

	require.Equal(t, http.StatusCreated, createResp.StatusCode)

	t.Cleanup(func() {
		resp, delErr := doLambdaRequest(context.Background(), http.MethodDelete,
			server.URL+"/2015-03-31/functions/copy-fn", "", nil)
		if delErr == nil {
			_ = resp.Body.Close()
		}
	})

	invokeCtx, cancel := context.WithTimeout(ctx, lambdaInvokeTimeout)
	defer cancel()

	resp, err := doLambdaRequest(invokeCtx, http.MethodPost,
		server.URL+"/2015-03-31/functions/copy-fn/invocations", "application/json", strings.NewReader("{}"))
	require.NoError(t, err)

	defer resp.Body.Close()

	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(got))
	assert.JSONEq(t, `{"delivery":"copy"}`, string(got))
}
