package lambda

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type idleStreamer struct{}

func (idleStreamer) StreamLogs(ctx context.Context, _ string, _, _ io.Writer) error {
	<-ctx.Done()

	return nil
}

func TestLogRecorder_TailAndSettle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		lateAfter time.Duration
		bulk      int
		wantLate  bool
		wantStart bool
	}{
		{name: "late line within idle window", lateAfter: 10 * time.Millisecond, wantLate: true, wantStart: true},
		{name: "late line after idle window", lateAfter: 100 * time.Millisecond, wantStart: true},
		{name: "tail keeps last four kilobytes", bulk: 2 * logTailBytes},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				r := newLogRecorder()
				r.follow(idleStreamer{}, "c")
				t.Cleanup(r.stop)

				r.begin("req-1")

				if tt.bulk > 0 {
					r.lines([]string{strings.Repeat("x", tt.bulk)})
				}

				if tt.lateAfter > 0 {
					time.AfterFunc(tt.lateAfter, func() { r.lines([]string{"late-line"}) })
				}

				r.finish(t.Context(), "req-1", false)

				tail := r.takeTail("req-1")
				assert.Equal(t, tt.wantLate, strings.Contains(tail, "late-line"))
				assert.Equal(t, tt.wantStart, strings.Contains(tail, "START RequestId: req-1"))
				assert.LessOrEqual(t, len(tail), logTailBytes)
				assert.True(t, strings.HasSuffix(strings.TrimSpace(tail), "Max Memory Used: 128 MB"), tail)
				assert.Empty(t, r.takeTail("req-1"), "a tail is handed out once")

				synctest.Wait()
			})
		})
	}
}

func TestLogRecorder_ExitWaitsForOutputEOF(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		r := newLogRecorder()
		r.follow(idleStreamer{}, "c")

		time.AfterFunc(time.Second, r.stop)
		time.AfterFunc(time.Second-time.Millisecond, func() { r.lines([]string{"last-words"}) })

		r.finish(t.Context(), "req-1", true, "Runtime.ExitError")

		tail := r.takeTail("req-1")
		require.Contains(t, tail, "last-words")
		assert.Less(t, strings.Index(tail, "last-words"), strings.Index(tail, "Runtime.ExitError"))
		assert.Less(t, strings.Index(tail, "Runtime.ExitError"), strings.Index(tail, "END RequestId: req-1"))
		assert.Contains(t, tail, "START RequestId: req-1")
	})
}

var errStreamDeleted = errors.New("log stream deleted")

type batchCWL struct {
	putErrs []error
	batches [][]string
	mu      sync.Mutex
	ensures int
}

func (m *batchCWL) EnsureLogGroupAndStream(_, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.ensures++

	return nil
}

func (m *batchCWL) PutLogLines(_, _ string, msgs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.putErrs) > 0 {
		err := m.putErrs[0]
		m.putErrs = m.putErrs[1:]

		return err
	}

	m.batches = append(m.batches, append([]string(nil), msgs...))

	return nil
}

func (m *batchCWL) delivered() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	var out []string
	for _, b := range m.batches {
		out = append(out, b...)
	}

	return out
}

func TestLogRecorder_InitOutputInFirstTail(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		r := newLogRecorder()
		r.lines([]string{"init-marker"})
		r.begin("req-1")
		r.finish(t.Context(), "req-1", false)

		tail := r.takeTail("req-1")
		require.Contains(t, tail, "init-marker")
		assert.Less(t, strings.Index(tail, "init-marker"), strings.Index(tail, "START RequestId: req-1"))
	})
}

func TestLogRecorder_PutBatchesStayWithinLimits(t *testing.T) {
	t.Parallel()

	const (
		maxBytes = 1024 * 1024
		overhead = 26
	)

	tests := []struct {
		name  string
		size  int
		count int
	}{
		{name: "four max-size lines", size: maxLogLineBytes, count: 4},
		{name: "many small lines", size: 10, count: 2500},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cw := &batchCWL{}
				r := newLogRecorder()
				r.cwl = cw

				msgs := make([]string, tt.count)
				for i := range msgs {
					msgs[i] = strings.Repeat("x", tt.size)
				}

				r.lines(msgs)
				synctest.Wait()

				require.Len(t, cw.delivered(), tt.count)

				for _, b := range cw.batches {
					size := 0
					for _, m := range b {
						size += len(m) + overhead
					}

					assert.LessOrEqual(t, size, maxBytes)
					assert.LessOrEqual(t, len(b), logPutBatch)
				}
			})
		})
	}
}

func TestLogRecorder_RecoversWhenStreamDisappears(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cw := &batchCWL{}
		r := newLogRecorder()
		r.cwl = cw

		r.lines([]string{"first"})
		synctest.Wait()

		cw.mu.Lock()
		cw.putErrs = []error{errStreamDeleted}
		cw.mu.Unlock()

		r.lines([]string{"second"})
		synctest.Wait()

		assert.Equal(t, []string{"first", "second"}, cw.delivered())
		assert.Equal(t, 2, cw.ensures, "the target is ensured again after a failed put")
	})
}

func TestLineAssembler_SplitsOversizedLines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  int
	}{
		{name: "complete line", input: strings.Repeat("a", 2*maxLogLineBytes+5) + "\n", want: 3},
		{name: "partial buffer", input: strings.Repeat("a", maxLogLineBytes+5), want: 2},
		{name: "multibyte runes stay whole", input: strings.Repeat("\u00e9", maxLogLineBytes) + "\n", want: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cw := &batchCWL{}
				r := newLogRecorder()
				r.cwl = cw

				_, err := (&lineAssembler{r: r}).Write([]byte(tt.input))
				require.NoError(t, err)
				synctest.Wait()

				got := cw.delivered()
				require.Len(t, got, tt.want)

				for _, m := range got {
					assert.LessOrEqual(t, len(m), maxLogLineBytes)
					assert.True(t, utf8.ValidString(m))
				}

				assert.Equal(t, strings.TrimSuffix(tt.input, "\n"), strings.Join(got, ""))
			})
		})
	}
}

type partialStreamer struct{ text string }

func (p partialStreamer) StreamLogs(ctx context.Context, _ string, out, _ io.Writer) error {
	_, _ = io.WriteString(out, p.text)
	<-ctx.Done()

	return nil
}

func TestLogRecorder_FinishFlushesPartialLine(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		r := newLogRecorder()
		r.follow(partialStreamer{text: "no-newline-marker"}, "c")
		t.Cleanup(r.stop)

		r.begin("req-1")
		r.finish(t.Context(), "req-1", false)

		tail := r.takeTail("req-1")
		require.Contains(t, tail, "no-newline-marker")
		assert.Less(t, strings.Index(tail, "no-newline-marker"), strings.Index(tail, "END RequestId: req-1"))

		synctest.Wait()
	})
}

func TestRuntimeServer_ResponseDuringLogSettleIsNotTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const timeout = time.Second

		srv := newRuntimeServer(0)
		srv.logs.follow(idleStreamer{}, "c")

		inv := &pendingInvocation{requestID: "req-1", result: make(chan invocationResult, 1)}
		srv.pending.Store("req-1", inv)
		srv.logs.begin("req-1")

		stopChatter := make(chan struct{})

		go func() {
			for {
				select {
				case <-stopChatter:
					return
				case <-time.After(10 * time.Millisecond):
					srv.logs.lines([]string{"chatter"})
				}
			}
		}()

		time.AfterFunc(timeout-100*time.Millisecond, func() {
			const path = "/2018-06-01/runtime/invocation/req-1/response"

			req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, path, strings.NewReader(`{}`))
			srv.handleInvocationResult(httptest.NewRecorder(), req)
		})

		payload, isError, _, err := srv.awaitResult(t.Context(), inv, "req-1", timeout)
		close(stopChatter)
		srv.logs.stop()

		require.NoError(t, err)
		assert.False(t, isError)
		assert.JSONEq(t, `{}`, string(payload))

		synctest.Wait()
	})
}

func TestRuntimeServer_CancelledCallerStillEndsLog(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		srv := newRuntimeServer(0)
		inv := &pendingInvocation{requestID: "req-1", result: make(chan invocationResult, 1)}
		srv.pending.Store("req-1", inv)
		srv.logs.begin("req-1")

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, _, _, err := srv.awaitResult(ctx, inv, "req-1", time.Minute)
		require.ErrorIs(t, err, context.Canceled)

		tail := srv.logs.takeTail("req-1")
		assert.Contains(t, tail, "END RequestId: req-1")
	})
}

func TestRuntimeServer_UnansweredLogNamesExit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		want   string
		notIn  string
		exited bool
	}{
		{name: "runtime exited", exited: true, want: "Runtime.ExitError", notIn: "Task timed out"},
		{name: "timed out", want: "Task timed out", notIn: "Runtime.ExitError"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				srv := newRuntimeServer(0)
				srv.logs.begin("req-1")

				if tt.exited {
					srv.markExited(3)
				}

				srv.finishUnanswered(t.Context(), "req-1", time.Second)

				tail := srv.logs.takeTail("req-1")
				assert.Contains(t, tail, tt.want)
				assert.NotContains(t, tail, tt.notIn)
			})
		})
	}
}

type blockingLogRuntime struct {
	exitedRuntime
	reads int
}

func (r *blockingLogRuntime) ReadLogs(ctx context.Context, _, _ string, _ bool, _, _ io.Writer) error {
	r.reads++
	<-ctx.Done()

	return ctx.Err()
}

func TestExitArchitectureError_BoundedAndNativeSkipped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		arch      string
		wantReads int
	}{
		{name: "foreign read is bounded", arch: foreignArchitecture(), wantReads: 1},
		{name: "native skips the read", arch: hostArchitecture()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				rt := &blockingLogRuntime{}
				b := &InMemoryBackend{docker: rt}

				fn := &FunctionConfiguration{Architectures: []string{tt.arch}}
				err := b.exitArchitectureError(t.Context(), fn, "c")
				require.NoError(t, err)
				assert.Equal(t, tt.wantReads, rt.reads)
			})
		})
	}
}
