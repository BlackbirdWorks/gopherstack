package lambda

import (
	"context"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

const pipeLag = 200 * time.Millisecond

type pipeItem struct {
	text   string
	stderr bool
}

type laggyContainer struct {
	pipe    chan pipeItem
	execErr error
}

func newLaggyContainer() *laggyContainer { return &laggyContainer{pipe: make(chan pipeItem, 16)} }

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

func (c *laggyContainer) Exec(_ context.Context, _ string, cmd []string) (container.ExecResult, error) {
	if c.execErr != nil {
		return container.ExecResult{}, c.execErr
	}

	c.pipe <- pipeItem{text: cmd[len(cmd)-2] + "\n"}
	c.pipe <- pipeItem{text: cmd[len(cmd)-1] + "\n", stderr: true}

	return container.ExecResult{}, nil
}

func TestLogRecorder_TailHoldsOutputWrittenBeforeResponse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		execErr  error
		name     string
		wantFunc bool
	}{
		{name: "marker orders the pipe", wantFunc: true},
		{name: "exec failure keeps idle settle", execErr: container.ErrExecUnsupported},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				c := newLaggyContainer()
				c.execErr = tt.execErr

				r := newLogRecorder()
				r.follow(c, "c")

				r.begin("req-1")

				c.pipe <- pipeItem{text: "FUNC-STDOUT\n"}
				c.pipe <- pipeItem{text: "FUNC-STDERR\n", stderr: true}

				r.finish(t.Context(), "req-1", false)

				tail := r.takeTail("req-1")
				require.Contains(t, tail, "END RequestId: req-1")
				assert.NotContains(t, tail, "gopherstack-sync")
				assert.Equal(t, tt.wantFunc, strings.Contains(tail, "FUNC-STDOUT"), tail)
				assert.Equal(t, tt.wantFunc, strings.Contains(tail, "FUNC-STDERR"), tail)

				r.stop()
				synctest.Wait()
			})
		})
	}
}

func TestLogRecorder_AsyncSealKeepsInvocationsApart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		c := newLaggyContainer()

		r := newLogRecorder()
		r.follow(c, "c")

		r.begin("req-1")

		c.pipe <- pipeItem{text: "FUNC-ONE\n"}

		start := time.Now()
		r.finishAsync(t.Context(), "req-1")
		assert.Zero(t, time.Since(start), "response path must not wait for the marker")

		r.begin("req-2")

		c.pipe <- pipeItem{text: "FUNC-TWO\n"}

		r.finish(t.Context(), "req-2", false)

		first, second := r.takeTail("req-1"), r.takeTail("req-2")
		assert.Contains(t, first, "FUNC-ONE")
		assert.NotContains(t, first, "FUNC-TWO")
		assert.Contains(t, second, "FUNC-TWO")
		assert.NotContains(t, second, "FUNC-ONE")

		r.stop()
		synctest.Wait()
	})
}
