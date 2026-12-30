package lambda

import (
	"bufio"
	"context"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const pipeLag = 200 * time.Millisecond

type pipeItem struct {
	text   string
	stderr bool
}

type laggyContainer struct {
	pipe     chan pipeItem
	execDone chan struct{}
	dieAfter time.Duration
	dieEarly bool
	stuck    bool
}

func newLaggyContainer() *laggyContainer {
	return &laggyContainer{pipe: make(chan pipeItem, 16), execDone: make(chan struct{})}
}

func (c *laggyContainer) StreamLogs(ctx context.Context, _ string, out, errw io.Writer) error {
	for {
		select {
		case it := <-c.pipe:
			select {
			case <-time.After(pipeLag):
			case <-ctx.Done():
				return nil
			}

			w := out
			if it.stderr {
				w = errw
			}

			_, _ = io.WriteString(w, it.text)
		case <-ctx.Done():
			return nil
		}
	}
}

func (c *laggyContainer) ExecStdin(
	ctx context.Context, _ string, _ []string, stdin io.Reader, _ io.Writer, _, _ uint,
) (int, error) {
	defer close(c.execDone)

	switch {
	case c.dieEarly:
		return 1, nil
	case c.stuck:
		<-ctx.Done()

		return 0, ctx.Err()
	case c.dieAfter > 0:
		select {
		case <-time.After(c.dieAfter):
			return 1, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}

	sc := bufio.NewScanner(stdin)
	for sc.Scan() {
		c.pipe <- pipeItem{text: sc.Text() + "\n"}
		c.pipe <- pipeItem{text: sc.Text() + "\n", stderr: true}
	}

	return 0, nil
}

type logsOnly struct{ c *laggyContainer }

func (l logsOnly) StreamLogs(ctx context.Context, id string, out, errw io.Writer) error {
	return l.c.StreamLogs(ctx, id, out, errw)
}

func TestLogRecorder_TailHoldsOutputWrittenBeforeResponse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		dieEarly bool
		noStdin  bool
		wantFunc bool
	}{
		{name: "marker orders the pipe", wantFunc: true},
		{name: "no stdin exec keeps idle settle", noStdin: true},
		{name: "channel dead keeps idle settle", dieEarly: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				c := newLaggyContainer()
				c.dieEarly = tt.dieEarly

				cwl := &batchCWL{}
				r := newLogRecorder()
				r.cwl = cwl

				if tt.noStdin {
					r.follow(logsOnly{c}, "c")
				} else {
					r.follow(c, "c")
				}

				r.begin("req-1")

				c.pipe <- pipeItem{text: "FUNC-STDOUT\n"}
				c.pipe <- pipeItem{text: "FUNC-STDERR\n", stderr: true}

				start := time.Now()
				r.finish(t.Context(), "req-1", false)

				assert.LessOrEqual(t, time.Since(start), logSettleMax)

				tail := r.takeTail("req-1")
				require.Contains(t, tail, "END RequestId: req-1")
				assert.Equal(t, tt.wantFunc, strings.Contains(tail, "FUNC-STDOUT"), tail)
				assert.Equal(t, tt.wantFunc, strings.Contains(tail, "FUNC-STDERR"), tail)

				r.stop()
				synctest.Wait()

				assert.NotContains(t, tail, "gopherstack-sync")
				assert.NotContains(t, strings.Join(cwl.delivered(), "\n"), "gopherstack-sync")
			})
		})
	}
}

func TestLogRecorder_StopReleasesMarkerChannel(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		c := newLaggyContainer()
		r := newLogRecorder()
		r.follow(c, "c")

		r.begin("req-1")
		r.finish(t.Context(), "req-1", false)

		select {
		case <-c.execDone:
			t.Fatal("marker exec ended before stop")
		default:
		}

		r.stop()
		synctest.Wait()

		select {
		case <-c.execDone:
		default:
			t.Fatal("marker exec still running after stop")
		}
	})
}

func TestLogRecorder_ConcurrentContainersKeepTokensApart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		containers := []*laggyContainer{newLaggyContainer(), newLaggyContainer()}
		recorders := []*logRecorder{newLogRecorder(), newLogRecorder()}
		words := []string{"ALPHA", "BRAVO"}

		for i, r := range recorders {
			r.follow(containers[i], "c")
			r.begin("req")
			containers[i].pipe <- pipeItem{text: words[i] + "\n"}
		}

		done := make(chan struct{}, len(recorders))

		for _, r := range recorders {
			go func() {
				r.finish(t.Context(), "req", false)
				done <- struct{}{}
			}()
		}

		for range recorders {
			<-done
		}

		for i, r := range recorders {
			tail := r.takeTail("req")
			assert.Contains(t, tail, words[i])
			assert.NotContains(t, tail, words[1-i])

			r.stop()
		}

		synctest.Wait()
	})
}

func TestLogRecorder_MarkerChannelFailuresStayWithinOneSettleBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		setup func(c *laggyContainer)
		want  []time.Duration
	}{
		{
			name:  "late death shares the budget",
			setup: func(c *laggyContainer) { c.dieAfter = logSettleMax - logSettleIdle/2 },
			want:  []time.Duration{logSettleMax},
		},
		{
			name:  "stuck channel is retired after one wait",
			setup: func(c *laggyContainer) { c.stuck = true },
			want:  []time.Duration{logSettleMax, logSettleIdle},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				c := newLaggyContainer()
				tt.setup(c)

				r := newLogRecorder()
				r.follow(c, "c")

				for i, limit := range tt.want {
					id := "req-" + string(rune('a'+i))
					r.begin(id)

					start := time.Now()
					r.finish(t.Context(), id, false)
					assert.LessOrEqual(t, time.Since(start), limit, id)
				}

				r.stop()
				synctest.Wait()
			})
		})
	}
}

func TestLineAssembler_SyncMarkers(t *testing.T) {
	t.Parallel()

	tok := logSyncMarker + strings.Repeat("a", 32)
	long := strings.Repeat("x", maxLogLineBytes-5)

	tests := []struct {
		name     string
		want     string
		writes   []string
		waiting  bool
		wantSeen uint8
	}{
		{
			name:   "user text after the marker is kept",
			writes: []string{"before" + logSyncMarker + "user payload\n"},
			want:   "before" + logSyncMarker + "user payload",
		},
		{
			name:   "late echo is filtered without a waiter",
			writes: []string{"x" + tok + "\n"},
			want:   "x",
		},
		{
			name:     "token after a near-limit line",
			writes:   []string{long + tok + "\n"},
			want:     long,
			waiting:  true,
			wantSeen: 1,
		},
		{
			name:     "token split across an oversize flush",
			writes:   []string{long + strings.Repeat("y", 10) + tok[:5], tok[5:] + "\n"},
			want:     long + strings.Repeat("y", 10),
			waiting:  true,
			wantSeen: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cw := &batchCWL{}
				r := newLogRecorder()
				r.cwl = cw
				r.syncSeen = map[string]uint8{}

				if tt.waiting {
					r.syncSeen[tok] = 0
				}

				a := &lineAssembler{r: r}

				for _, w := range tt.writes {
					_, err := a.Write([]byte(w))
					require.NoError(t, err)
				}

				synctest.Wait()

				assert.Equal(t, tt.want, strings.Join(cw.delivered(), ""))
				assert.Equal(t, tt.wantSeen, r.syncSeen[tok])
			})
		})
	}
}
