package lambda

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

func TestCodeCarryingOps_SignedRequestSize(t *testing.T) {
	t.Parallel()

	const mib = 1 << 20

	tests := []struct {
		name     string
		wantCode string
		zipBytes int
		limit    int64
		wantHTTP int
	}{
		{name: "create over old cap", zipBytes: 13 * mib, wantHTTP: http.StatusCreated},
		{name: "create over limit", zipBytes: 14 * mib, limit: 17 * mib,
			wantHTTP: http.StatusRequestEntityTooLarge, wantCode: "RequestEntityTooLargeException"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := NewInMemoryBackend(
				nil, nil, Settings{CreateFunctionRequestSize: tt.limit}, "000000000000", "us-east-1",
			)
			h := NewHandler(backend)
			h.AccountID = "000000000000"
			h.DefaultRegion = "us-east-1"

			registry := service.NewRegistry()
			require.NoError(t, registry.Register(h))

			e := echo.New()
			e.Use(httputils.NewSigV4Validator("test").WithBodyLimiters(h).EchoMiddleware())
			e.Use(service.NewServiceRouter(registry).RouteHandler())

			raw, err := json.Marshal(map[string]any{
				"FunctionName": "f", "Runtime": "provided.al2023", "Handler": "bootstrap",
				"Role": "arn:aws:iam::000000000000:role/r",
				"Code": map[string]any{"ZipFile": make([]byte, tt.zipBytes)},
			}, jsonx.V1())
			require.NoError(t, err)

			req := httptest.NewRequest(http.MethodPost, "/2015-03-31/functions", bytes.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")

			sum := sha256.Sum256(raw)
			require.NoError(t, v4.NewSigner().SignHTTP(
				context.Background(), aws.Credentials{AccessKeyID: "AKID", SecretAccessKey: "test"},
				req, hex.EncodeToString(sum[:]), "lambda", "us-east-1", time.Now(),
			))
			require.Empty(t, req.Header.Get("X-Amz-Content-Sha256"))

			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantHTTP, rec.Code, rec.Body.String())
			assert.Equal(t, tt.wantCode, rec.Header().Get("X-Amzn-Errortype"))
		})
	}
}
