package gcp_test

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

var dumpLogsOnce sync.Once //nolint:gochecknoglobals // one dump per test binary run

// dumpContainerLogsOnFailure prints the emulator's exit state and logs when t fails, once per run.
func dumpContainerLogsOnFailure(t *testing.T) {
	t.Helper()

	t.Cleanup(func() {
		if !t.Failed() || sharedContainer == nil {
			return
		}

		dumpLogsOnce.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			if st, err := sharedContainer.State(ctx); err == nil {
				t.Logf("emulator container state: status=%s running=%t exit=%d oomkilled=%t error=%q",
					st.Status, st.Running, st.ExitCode, st.OOMKilled, st.Error)
			} else {
				t.Logf("emulator container state unavailable: %v", err)
			}

			logs, err := sharedContainer.Logs(ctx)
			if err != nil {
				t.Logf("emulator container logs unavailable: %v", err)

				return
			}
			defer logs.Close()

			out, err := io.ReadAll(logs)
			if err != nil {
				t.Logf("reading emulator container logs: %v", err)
			}

			t.Logf("emulator container logs:\n%s", out)
		})
	})
}
