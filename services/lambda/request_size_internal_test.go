package lambda

import (
	"bytes"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

func TestCodeCarryingOps_RequestSize(t *testing.T) {
	t.Parallel()

	const (
		mib      = 1 << 20
		zipBytes = 13 * mib
	)

	tests := []struct {
		name     string
		op       string
		wantCode string
		limit    int64
		wantHTTP int
	}{
		{name: "create over old cap", op: "create", limit: 0, wantHTTP: http.StatusCreated},
		{name: "create over limit", op: "create", limit: 17 * mib, wantHTTP: http.StatusRequestEntityTooLarge,
			wantCode: "RequestEntityTooLargeException"},
		{name: "update over old cap", op: "update", limit: 0, wantHTTP: http.StatusOK},
		{name: "update over limit", op: "update", limit: 17 * mib, wantHTTP: http.StatusRequestEntityTooLarge,
			wantCode: "RequestEntityTooLargeException"},
		{name: "layer over old cap", op: "layer", limit: 0, wantHTTP: http.StatusCreated},
		{name: "layer over limit", op: "layer", limit: 17 * mib, wantHTTP: http.StatusRequestEntityTooLarge,
			wantCode: "RequestEntityTooLargeException"},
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
			e.Use(service.NewServiceRouter(registry).RouteHandler())

			do := func(method, path string, body any) *httptest.ResponseRecorder {
				raw, err := json.Marshal(body, jsonx.V1())
				require.NoError(t, err)

				req := httptest.NewRequest(method, path, bytes.NewReader(raw))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				e.ServeHTTP(rec, req)

				return rec
			}

			small := []byte("PK")
			big := make([]byte, zipBytes)
			create := func(zip []byte) map[string]any {
				return map[string]any{
					"FunctionName": "f", "Runtime": "provided.al2023", "Handler": "bootstrap",
					"Role": "arn:aws:iam::000000000000:role/r", "Code": map[string]any{"ZipFile": zip},
				}
			}

			var rec *httptest.ResponseRecorder

			switch tt.op {
			case "create":
				rec = do(http.MethodPost, "/2015-03-31/functions", create(big))
			case "update":
				require.Equal(t, http.StatusCreated, do(http.MethodPost, "/2015-03-31/functions", create(small)).Code)
				rec = do(http.MethodPut, "/2015-03-31/functions/f/code", map[string]any{"ZipFile": big})
			case "layer":
				rec = do(http.MethodPost, "/2018-10-31/layers/l/versions", map[string]any{
					"Content": map[string]any{"ZipFile": big},
				})
			}

			assert.Equal(t, tt.wantHTTP, rec.Code, rec.Body.String())
			assert.Equal(t, tt.wantCode, rec.Header().Get("X-Amzn-Errortype"))
		})
	}
}

func TestHandler_RequestBodyLimit(t *testing.T) {
	t.Parallel()

	const limit = 70_167_211

	tests := []struct {
		name   string
		method string
		path   string
		want   int64
	}{
		{name: "create function", method: http.MethodPost, path: "/2015-03-31/functions", want: limit},
		{name: "update code", method: http.MethodPut, path: "/2015-03-31/functions/f/code", want: limit},
		{name: "publish layer", method: http.MethodPost, path: "/2018-10-31/layers/l/versions", want: limit},
		{name: "list functions", method: http.MethodGet, path: "/2015-03-31/functions", want: 0},
		{name: "s3 put code", method: http.MethodPut, path: "/bucket/code", want: 0},
		{name: "s3 nested code", method: http.MethodPut, path: "/bucket/a/functions/f/code", want: 0},
		{name: "other functions post", method: http.MethodPost, path: "/functions", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := NewHandler(NewInMemoryBackend(nil, nil, Settings{}, "000000000000", "us-east-1"))
			req := httptest.NewRequest(tt.method, tt.path, nil)

			assert.Equal(t, tt.want, h.RequestBodyLimit(req))
		})
	}
}
