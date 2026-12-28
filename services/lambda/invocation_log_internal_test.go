package lambda

import (
	"context"
	"encoding/base64"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc/portalloctest"
	"github.com/blackbirdworks/gopherstack/pkgs/testclient"
)

type fakeChunk struct {
	text   string
	stderr bool
}

// fakeContainerLog replays its history to every StreamLogs caller, like docker logs --follow.
type fakeContainerLog struct {
	cond    *sync.Cond
	exit    chan int
	hist    []fakeChunk
	reads   []int
	mu      sync.Mutex
	exiting bool
}

func newFakeContainerLog() *fakeContainerLog {
	c := &fakeContainerLog{exit: make(chan int, 1)}
	c.cond = sync.NewCond(&c.mu)

	return c
}

// print appends output and returns once every attached stream has consumed it.
func (c *fakeContainerLog) print(stderr bool, text string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.hist = append(c.hist, fakeChunk{text: text, stderr: stderr})
	c.cond.Broadcast()

	for !c.caughtUp() {
		c.cond.Wait()
	}
}

func (c *fakeContainerLog) caughtUp() bool {
	if len(c.reads) == 0 {
		return false
	}

	for _, n := range c.reads {
		if n < len(c.hist) {
			return false
		}
	}

	return true
}

// die ends the output stream and reports the exit code.
func (c *fakeContainerLog) die(code int) {
	c.mu.Lock()
	c.exiting = true
	c.cond.Broadcast()
	c.mu.Unlock()

	c.exit <- code
}

func (c *fakeContainerLog) stream(ctx context.Context, stdout, stderr io.Writer) {
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.cond.Broadcast()
		c.mu.Unlock()
	})
	defer stop()

	c.mu.Lock()
	defer c.mu.Unlock()

	slot := len(c.reads)
	c.reads = append(c.reads, 0)
	c.cond.Broadcast()

	defer func() {
		c.reads[slot] = math.MaxInt
		c.cond.Broadcast()
	}()

	for {
		for c.reads[slot] < len(c.hist) {
			ch := c.hist[c.reads[slot]]

			c.mu.Unlock()

			w := stdout
			if ch.stderr {
				w = stderr
			}

			_, _ = io.WriteString(w, ch.text)

			c.mu.Lock()
			c.reads[slot]++
			c.cond.Broadcast()
		}

		if c.exiting || ctx.Err() != nil {
			return
		}

		c.cond.Wait()
	}
}

type scriptRuntime struct {
	container.Runtime
	ctr    *fakeContainerLog
	script func(api string, c *fakeContainerLog)
}

func (r *scriptRuntime) CreateAndStart(_ context.Context, spec container.Spec) (string, error) {
	r.ctr = newFakeContainerLog()

	for _, kv := range spec.Env {
		if api, ok := strings.CutPrefix(kv, "AWS_LAMBDA_RUNTIME_API="); ok {
			go r.script(api, r.ctr)
		}
	}

	return "ctr-1", nil
}

func (r *scriptRuntime) StopAndRemove(context.Context, string) error { return nil }

func (r *scriptRuntime) StreamLogs(ctx context.Context, _ string, stdout, stderr io.Writer) error {
	r.ctr.stream(ctx, stdout, stderr)

	return nil
}

func (r *scriptRuntime) WaitExit(ctx context.Context, _ string) (int, error) {
	select {
	case code := <-r.ctr.exit:
		return code, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// streamCWLogs records lines per stream and signals each write.
type streamCWLogs struct {
	streams map[string][]string
	notify  chan struct{}
	mu      sync.Mutex
}

func newStreamCWLogs() *streamCWLogs {
	return &streamCWLogs{streams: map[string][]string{}, notify: make(chan struct{}, 1)}
}

func (m *streamCWLogs) EnsureLogGroupAndStream(group, stream string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.streams[group+"|"+stream]; !ok {
		m.streams[group+"|"+stream] = nil
	}

	return nil
}

func (m *streamCWLogs) PutLogLines(group, stream string, msgs []string) error {
	m.mu.Lock()
	m.streams[group+"|"+stream] = append(m.streams[group+"|"+stream], msgs...)
	m.mu.Unlock()

	select {
	case m.notify <- struct{}{}:
	default:
	}

	return nil
}

func (m *streamCWLogs) all() map[string][]string {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := map[string][]string{}
	for k, v := range m.streams {
		out[k] = append([]string(nil), v...)
	}

	return out
}

// waitFor blocks until the function's single log stream satisfies done.
func (m *streamCWLogs) waitFor(t *testing.T, done func(lines []string) bool) []string {
	t.Helper()

	for {
		for _, lines := range m.all() {
			if done(lines) {
				return lines
			}
		}

		select {
		case <-m.notify:
		case <-t.Context().Done():
			require.FailNow(t, "log stream never reached the expected state", "streams: %v", m.all())
		}
	}
}

func hasLinePrefix(lines []string, prefix string) bool {
	for _, l := range lines {
		if strings.HasPrefix(l, prefix) {
			return true
		}
	}

	return false
}

type plainRuntime struct {
	container.Runtime
	inner *scriptRuntime
}

func (r *plainRuntime) CreateAndStart(ctx context.Context, spec container.Spec) (string, error) {
	return r.inner.CreateAndStart(ctx, spec)
}

func (r *plainRuntime) StopAndRemove(context.Context, string) error { return nil }

func (r *plainRuntime) WaitExit(ctx context.Context, id string) (int, error) {
	return r.inner.WaitExit(ctx, id)
}

func runtimeLoop(t *testing.T, api string, c *fakeContainerLog, ids chan<- string) {
	t.Helper()

	runtimeLoopOutput(t, api, c, ids, true)
}

func runtimeLoopOutput(t *testing.T, api string, c *fakeContainerLog, ids chan<- string, output bool) {
	t.Helper()

	client := testclient.New(t)
	base := "http://" + api + "/2018-06-01/runtime/invocation/"

	if output {
		c.print(false, "INIT-STDOUT-marker\n")
		c.print(true, "INIT-STDERR-marker\n")
	}

	for {
		res, err := client.Get(base + "next")
		if err != nil {
			return
		}

		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()

		id := res.Header.Get("Lambda-Runtime-Aws-Request-Id")

		if output {
			c.print(false, "INVOKE-STDOUT-marker\n")
			c.print(true, "INVOKE-STDERR-marker\n")
		}

		resp, err := client.Post(base+id+"/response", "application/json", strings.NewReader(`"ok-payload"`))
		if err != nil {
			return
		}

		_ = resp.Body.Close()

		ids <- id
	}
}

func TestInvocationLogs_ReachCloudWatchAndLogResult(t *testing.T) {
	t.Parallel()

	tests := []struct {
		script     func(t *testing.T, api string, c *fakeContainerLog, ids chan<- string)
		name       string
		wantNoLine string
		wantLines  []string
		wantTail   []string
		wantExit   bool
		noFollow   bool
	}{
		{
			name: "healthy runtime",
			script: func(t *testing.T, api string, c *fakeContainerLog, ids chan<- string) {
				t.Helper()
				runtimeLoop(t, api, c, ids)
			},
			wantLines: []string{
				"INIT-STDOUT-marker", "INIT-STDERR-marker", "START RequestId: ",
				"INVOKE-STDOUT-marker", "INVOKE-STDERR-marker", "END RequestId: ", "REPORT RequestId: ",
			},
			wantTail: []string{
				"START RequestId: ", "INVOKE-STDOUT-marker", "INVOKE-STDERR-marker", "END RequestId: ",
			},
			wantNoLine: "ok-payload",
		},
		{
			name: "no output stream",
			script: func(t *testing.T, api string, c *fakeContainerLog, ids chan<- string) {
				t.Helper()
				runtimeLoopOutput(t, api, c, ids, false)
			},
			wantLines:  []string{"START RequestId: ", "END RequestId: ", "REPORT RequestId: "},
			wantTail:   []string{"START RequestId: ", "END RequestId: ", "REPORT RequestId: "},
			wantNoLine: "ok-payload",
			noFollow:   true,
		},
		{
			name: "exits during init",
			script: func(t *testing.T, _ string, c *fakeContainerLog, _ chan<- string) {
				t.Helper()

				c.print(false, `{"level":"error","msg":"INITFAIL-STDOUT-marker"}`+"\n")
				c.print(true, `{"level":"error","msg":"INITFAIL-STDERR-marker"}`+"\n")
				c.die(1)
			},
			wantLines: []string{
				"INITFAIL-STDOUT", "INITFAIL-STDERR", "START RequestId: ", "Runtime.ExitError", "END RequestId: ",
				"REPORT RequestId: ",
			},
			wantTail: []string{"INITFAIL-STDOUT", "INITFAIL-STDERR", "START RequestId: ", "Runtime.ExitError"},
			wantExit: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ids := make(chan string, 8)
			script := &scriptRuntime{script: func(api string, c *fakeContainerLog) { tt.script(t, api, c, ids) }}

			var rt container.Runtime = script
			if tt.noFollow {
				rt = &plainRuntime{inner: script}
			}

			settings := DefaultSettings()
			settings.DockerHost = "127.0.0.1"

			b := NewInMemoryBackend(rt, portalloctest.New(t, 10), settings, "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			cw := newStreamCWLogs()
			b.SetCWLogsBackend(cw)

			require.NoError(t, b.CreateFunction(&FunctionConfiguration{
				FunctionName: "fn", FunctionArn: "arn:aws:lambda:us-east-1:000000000000:function:fn",
				PackageType: PackageTypeZip, Runtime: "provided.al2023", Handler: "bootstrap", MemorySize: 128,
				Timeout: 5, ZipData: archiveZip(t), State: FunctionStateActive,
			}))

			result, logResult, _, status, err := b.InvokeFunctionWithQualifier(
				t.Context(), "fn", "", "", LogTypeTail, InvocationTypeRequestResponse, []byte(`{}`),
			)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, status)

			tail, err := base64.StdEncoding.DecodeString(logResult)
			require.NoError(t, err)

			for _, want := range tt.wantTail {
				assert.Contains(t, string(tail), want, "LogResult")
			}

			lines := cw.waitFor(t, func(l []string) bool { return hasLinePrefix(l, "REPORT RequestId: ") })

			for _, want := range tt.wantLines {
				assert.Contains(t, strings.Join(lines, "\n"), want, "CloudWatch Logs")
			}

			if tt.wantNoLine != "" {
				assert.NotContains(t, strings.Join(lines, "\n"), tt.wantNoLine)
				assert.NotContains(t, string(tail), tt.wantNoLine)
			}

			reqID := requestIDOf(lines[indexOfPrefix(lines, "START RequestId: ")])
			for _, prefix := range []string{"START RequestId: ", "END RequestId: ", "REPORT RequestId: "} {
				assert.Equal(t, reqID, requestIDOf(lines[indexOfPrefix(lines, prefix)]), prefix)
			}

			assert.Contains(t, string(tail), reqID, "LogResult carries the invocation's RequestId")

			if tt.wantExit {
				assert.Contains(t, string(result), reqID, "Runtime.ExitError carries the same RequestId")
			} else {
				assert.Equal(t, reqID, <-ids, "CloudWatch RequestId is the invocation's")
			}
		})
	}
}

func indexOfPrefix(lines []string, prefix string) int {
	for i, l := range lines {
		if strings.HasPrefix(l, prefix) {
			return i
		}
	}

	return 0
}

func requestIDOf(line string) string {
	_, rest, _ := strings.Cut(line, "RequestId: ")
	id, _, _ := strings.Cut(rest, "\t")
	id, _, _ = strings.Cut(id, " ")

	return id
}

func (r *scriptRuntime) Exec(context.Context, string, []string) (container.ExecResult, error) {
	return container.ExecResult{}, container.ErrExecUnsupported
}
