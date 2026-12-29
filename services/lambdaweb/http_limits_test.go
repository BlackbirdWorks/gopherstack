package lambdaweb_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	lwsdk "github.com/aws/aws-sdk-go-v2/service/lambdaweb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/services/lambdaweb"
)

const headLimit = 128 * 1024

func TestDataPlane_RequestHead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		proto    string
		padExtra int
		want     int
	}{
		{name: "head at limit", proto: "HTTP/1.1", padExtra: 0, want: http.StatusOK},
		{name: "head one byte over", proto: "HTTP/1.1", padExtra: 1, want: http.StatusRequestHeaderFieldsTooLarge},
		{name: "http 1.0", proto: "HTTP/1.0", want: http.StatusHTTPVersionNotSupported},
		{name: "http 2", proto: "HTTP/2.0", want: http.StatusHTTPVersionNotSupported},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d := newDataEnv(t)

			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.Host = d.domain

			if tc.proto == "HTTP/1.0" {
				r.ProtoMajor, r.ProtoMinor = 1, 0
			}

			if tc.proto == "HTTP/2.0" {
				r.ProtoMajor, r.ProtoMinor = 2, 0
			}

			fixed := len("GET / HTTP/1.1\r\n") + len("Host: ") + len(d.domain) + len("\r\n") +
				len("X-Pad: \r\n") + len("\r\n")
			r.Header.Set("X-Pad", strings.Repeat("a", headLimit-fixed+tc.padExtra))

			w := httptest.NewRecorder()
			require.True(t, d.backend.ServeEndpoint(w, r))
			assert.Equal(t, tc.want, w.Code)
		})
	}
}

func TestDataPlane_ConnectionNamedHeadersRemoved(t *testing.T) {
	t.Parallel()

	d := newDataEnv(t)

	resp := d.do(t, http.MethodGet, d.domain, "/", func(r *http.Request) {
		r.Header.Set("Connection", "X-Hop, X-Other")
		r.Header.Set("X-Hop", "1")
		r.Header.Set("X-Other", "2")
		r.Header.Set("X-Keep", "3")
	})
	require.Equal(t, http.StatusOK, resp.StatusCode)

	app, _ := d.launcher.apps.Load(d.rev1)
	seen := <-app.(*fakeApp).seen
	assert.Empty(t, seen.Header.Get("X-Hop"))
	assert.Empty(t, seen.Header.Get("X-Other"))
	assert.Equal(t, "3", seen.Header.Get("X-Keep"))
}

// gatedBody yields one chunk, then blocks until released.
type gatedBody struct {
	released chan struct{}
	blocked  chan struct{}
	sent     bool
}

func (g *gatedBody) Read(p []byte) (int, error) {
	if !g.sent {
		g.sent = true

		return copy(p, "first-"), nil
	}

	close(g.blocked)
	<-g.released

	return copy(p, "second"), io.EOF
}

// upstream records what reaches the execution environment.
type upstream struct {
	body  atomic.Value
	calls atomic.Int32
	size  atomic.Int64
}

func (u *upstream) RoundTrip(r *http.Request) (*http.Response, error) {
	u.calls.Add(1)

	b, _ := io.ReadAll(r.Body)
	u.body.Store(string(b))
	u.size.Store(r.ContentLength)

	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok")),
		Request: r,
	}, nil
}

type fixedEnv struct{}

func (fixedEnv) Addr() (string, int)   { return "127.0.0.1", 1 }
func (fixedEnv) Close(context.Context) {}

type fixedLauncher struct{}

func (fixedLauncher) Launch(context.Context, lambdaweb.LaunchSpec) (lambdaweb.Environment, error) {
	return fixedEnv{}, nil
}

func TestDataPlane_RequestBodyDeliveredInFull(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
	}{
		{name: "app sees nothing until body complete", want: "first-second"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := newTestEnv(t)
			up := &upstream{}
			env.backend.SetLauncher(fixedLauncher{})
			env.backend.SetUpstreamTransport(up)

			created := env.createFunction(t, "app")
			env.settle()

			domain := aws.ToString(created.Endpoint.DomainName)

			g := &gatedBody{released: make(chan struct{}), blocked: make(chan struct{})}
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", g)
			r.Host = domain
			r.ContentLength = -1
			w := httptest.NewRecorder()

			done := make(chan struct{})

			go func() {
				defer close(done)

				env.backend.ServeEndpoint(w, r)
			}()

			<-g.blocked
			assert.Zero(t, up.calls.Load(), "app reached before body complete")

			close(g.released)
			<-done

			assert.Equal(t, http.StatusOK, w.Code)
			assert.Equal(t, tc.want, up.body.Load())
			assert.Equal(t, int64(len(tc.want)), up.size.Load())
		})
	}
}

type zeroBody struct{ left int64 }

func (z *zeroBody) Read(p []byte) (int, error) {
	if z.left <= 0 {
		return 0, io.EOF
	}

	n := min(int64(len(p)), z.left)
	z.left -= n

	return int(n), nil
}

func TestDataPlane_RequestBodyIsBounded(t *testing.T) {
	t.Parallel()

	const over = 33 << 20

	tests := []struct {
		name      string
		length    int64
		bytes     int64
		status    int
		calls     int32
		wantClose bool
	}{
		{
			name: "declared too large", length: over, bytes: 0, status: http.StatusRequestEntityTooLarge,
			wantClose: true,
		},
		{
			name: "chunked too large", length: -1, bytes: over, status: http.StatusRequestEntityTooLarge,
			wantClose: true,
		},
		{name: "chunked within bound", length: -1, bytes: 10, status: http.StatusOK, calls: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := newTestEnv(t)
			up := &upstream{}
			env.backend.SetLauncher(fixedLauncher{})
			env.backend.SetUpstreamTransport(up)

			created := env.createFunction(t, "app")
			env.settle()

			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", &zeroBody{left: tc.bytes})
			r.Host = aws.ToString(created.Endpoint.DomainName)
			r.ContentLength = tc.length
			w := httptest.NewRecorder()

			require.True(t, env.backend.ServeEndpoint(w, r))
			assert.Equal(t, tc.status, w.Code)
			assert.Equal(t, tc.calls, up.calls.Load())
			assert.Equal(t, tc.wantClose, w.Header().Get("Connection") == "close",
				"a rejected body closes the connection so the server does not wait to drain it")
		})
	}
}

type stalledBody struct{ stop chan struct{} }

func (s stalledBody) Read([]byte) (int, error) {
	<-s.stop

	return 0, io.ErrUnexpectedEOF
}

func TestDataPlane_BodyReadHonorsInvocationTimeout(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)
	up := &upstream{}
	env.backend.SetLauncher(fixedLauncher{})
	env.backend.SetUpstreamTransport(up)

	created := env.createFunction(t, "app")
	env.settle()

	stop := make(chan struct{})
	defer close(stop)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", stalledBody{stop: stop})
	r.Host = aws.ToString(created.Endpoint.DomainName)
	r.ContentLength = -1
	w := httptest.NewRecorder()

	require.True(t, env.backend.ServeEndpoint(w, r))

	assert.Equal(t, http.StatusGatewayTimeout, w.Code)
	assert.Equal(t, "Runtime.RequestTimeout", w.Header().Get("Lambda-Web-Error-Type"))
	assert.Zero(t, up.calls.Load())
}

func TestDataPlane_EgressConnectorLogged(t *testing.T) {
	t.Parallel()

	const connector = "arn:aws:lambda:us-east-1:123456789012:network-connector:nc:1"

	tests := []struct {
		name      string
		connector string
		wantLog   bool
	}{
		{name: "connector set", connector: connector, wantLog: true},
		{name: "no connector"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := newTestEnv(t)
			env.backend.SetLauncher(fixedLauncher{})
			env.backend.SetUpstreamTransport(&upstream{})

			rc := revisionConfig()
			rc.ServiceConfig.EgressNetworkConnectorArn = aws.String(tc.connector)

			if tc.connector == "" {
				rc.ServiceConfig.EgressNetworkConnectorArn = nil
			}

			created, err := env.client.CreateWebFunction(t.Context(), &lwsdk.CreateWebFunctionInput{
				FunctionName: aws.String("app"), RevisionConfig: rc, EndpointConfig: endpointConfig(),
			})
			require.NoError(t, err)
			env.settle()

			var buf syncBuffer

			ctx := logger.Save(t.Context(), slog.New(slog.NewTextHandler(&buf, nil)))
			r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
			r.Host = aws.ToString(created.Endpoint.DomainName)
			w := httptest.NewRecorder()

			require.True(t, env.backend.ServeEndpoint(w, r))
			require.Equal(t, http.StatusOK, w.Code)

			got := buf.String()
			assert.Equal(t, tc.wantLog, strings.Contains(got, "would attach VPC network connector"), got)

			if tc.wantLog {
				assert.Contains(t, got, tc.connector)
			}
		})
	}
}

type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}
