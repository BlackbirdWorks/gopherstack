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
