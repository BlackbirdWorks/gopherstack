package lambdaweb_test

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/lambdaweb"
)

// statsEnv adds resource stats and a SIGTERM-grace outcome to an environment.
type statsEnv struct {
	lambdaweb.Environment
	sampled     chan struct{}
	stats       lambdaweb.EnvStats
	shutdownCPU time.Duration
	closing     atomic.Bool
	closed      atomic.Bool
	killed      bool
	// exitCPU is only visible once the environment has exited.
	exitCPU time.Duration
}

func (e *statsEnv) Stats(context.Context) (lambdaweb.EnvStats, bool) {
	st := e.stats

	if e.closed.Load() {
		st.CPUTime += e.exitCPU
	}

	if e.closing.Load() {
		st.CPUTime += e.shutdownCPU

		select {
		case e.sampled <- struct{}{}:
		default:
		}
	}

	return st, true
}

func (e *statsEnv) CloseWithin(ctx context.Context, _ time.Duration) bool {
	e.closing.Store(true)

	if e.shutdownCPU > 0 || e.exitCPU > 0 {
		select {
		case <-e.sampled:
		case <-time.After(time.Second): // unfixed code never samples during shutdown
		}
	}

	e.Close(ctx)
	e.closed.Store(true)

	return !e.killed
}

type statsLauncher struct {
	inner  *fakeLauncher
	stats  lambdaweb.EnvStats
	killed bool
	// shutdownCPU is CPU burned after SIGTERM.
	shutdownCPU time.Duration
	// exitCPU is CPU burned after the last sample a running environment can give.
	exitCPU time.Duration
}

func (l *statsLauncher) Launch(ctx context.Context, spec lambdaweb.LaunchSpec) (lambdaweb.Environment, error) {
	env, err := l.inner.Launch(ctx, spec)
	if err != nil {
		return nil, err
	}

	return &statsEnv{
		Environment: env, stats: l.stats, killed: l.killed, shutdownCPU: l.shutdownCPU, exitCPU: l.exitCPU,
		sampled: make(chan struct{}, 1),
	}, nil
}

func newStatsEnv(t *testing.T, killed bool) (*dataEnv, *fakeLogs, *fakeMetrics) {
	t.Helper()

	d, logs := newLoggedEnv(t, logOpts{})
	m := &fakeMetrics{}
	d.backend.SetMetricEmitter(m)
	d.backend.SetLauncher(&statsLauncher{
		inner: d.launcher,
		stats: lambdaweb.EnvStats{
			CPUTime: 1500 * time.Millisecond, MemoryBytes: 100 << 20, PeakMemoryBytes: 150 << 20,
		},
		killed: killed,
	})

	return d, logs, m
}

func recordOf(t *testing.T, evs []map[string]any, typ string) map[string]any {
	t.Helper()

	for _, ev := range evs {
		if ev["type"] == typ {
			rec, ok := ev["record"].(map[string]any)
			require.True(t, ok)

			return rec
		}
	}

	require.FailNow(t, "no event", typ)

	return nil
}

func TestEnvironmentStats(t *testing.T) {
	t.Parallel()

	d, logs, m := newStatsEnv(t, false)
	require.Equal(t, http.StatusOK, d.get(t).StatusCode)

	d.clock.Advance(61 * time.Second)
	d.backend.SweepEnvironments()

	require.Eventually(t, func() bool {
		return m.find(nsWeb, "EnvironmentCPUTime") != nil
	}, 5*time.Second, 5*time.Millisecond)

	assert.InDelta(t, 1500, m.sum(nsWeb, "EnvironmentCPUTime"), 0)
	assert.InDelta(t, 150, m.find(nsWeb, "EnvironmentMaxMemoryUsage").Value, 0)
	assert.Equal(t, "Megabytes", m.find(nsWeb, "EnvironmentMaxMemoryUsage").Unit)

	evs := events(t, logs, "/aws/lambda/web/app")

	initMetrics := recordOf(t, evs, "platform.initReport")["metrics"].(map[string]any)
	assert.InDelta(t, 1500, initMetrics["totalCpuTimeMs"], 0)
	assert.InDelta(t, 150, initMetrics["maxMemoryUsageMb"], 0)

	summary := recordOf(t, evs, "platform.invokeSummary")["metrics"].(map[string]any)
	assert.InDelta(t, 1500, summary["cpuTimeMs"], 0)
	assert.InDelta(t, 150, summary["maxMemoryUsageMb"], 0)
}

func TestSpinDownReportCPU(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cpu  time.Duration
		exit time.Duration
		want float64
	}{
		{name: "cpu during shutdown", cpu: 250 * time.Millisecond, want: 250},
		{name: "idle shutdown", cpu: 0, want: 0},
		{name: "cpu only visible after exit", exit: 50 * time.Millisecond, want: 50},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d, logs, _ := newStatsEnv(t, false)
			d.backend.SetLauncher(&statsLauncher{
				inner:       d.launcher,
				stats:       lambdaweb.EnvStats{CPUTime: 1500 * time.Millisecond, MemoryBytes: 100 << 20},
				shutdownCPU: tc.cpu,
				exitCPU:     tc.exit,
			})
			require.Equal(t, http.StatusOK, d.get(t).StatusCode)

			d.clock.Advance(6 * time.Minute)
			d.backend.SweepEnvironments()

			require.Eventually(t, func() bool {
				return slices.Contains(eventTypes(events(t, logs, "/aws/lambda/web/app")), "platform.spinDownReport")
			}, 5*time.Second, 5*time.Millisecond)

			rec := recordOf(t, events(t, logs, "/aws/lambda/web/app"), "platform.spinDownReport")
			metrics := rec["metrics"].(map[string]any)
			assert.InDelta(t, tc.want, metrics["totalCpuTimeMs"], 0)
		})
	}
}

func TestSpinDownReport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantStatus string
		wantLevel  string
		wantErr    string
		killed     bool
	}{
		{name: "exits on sigterm", wantStatus: "success", wantLevel: "INFO"},
		{name: "killed after grace", killed: true, wantStatus: "failure", wantLevel: "WARN",
			wantErr: "Runtime.SpinDownTimeout"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d, logs, _ := newStatsEnv(t, tc.killed)
			require.Equal(t, http.StatusOK, d.get(t).StatusCode)

			d.clock.Advance(6 * time.Minute)
			d.backend.SweepEnvironments()

			require.Eventually(t, func() bool {
				return len(eventTypes(events(t, logs, "/aws/lambda/web/app"))) > 0 &&
					slices.Contains(eventTypes(events(t, logs, "/aws/lambda/web/app")), "platform.spinDownReport")
			}, 5*time.Second, 5*time.Millisecond)

			evs := events(t, logs, "/aws/lambda/web/app")
			rec := recordOf(t, evs, "platform.spinDownReport")
			assert.Equal(t, tc.wantStatus, rec["status"])
			assert.Equal(t, tc.wantErr, stringOf(rec["errorType"]))

			for _, ev := range evs {
				if ev["type"] == "platform.spinDownReport" {
					assert.Equal(t, tc.wantLevel, ev["level"])
				}
			}

			inv := recordOf(t, evs, "platform.invokeReport")["metrics"].(map[string]any)
			assert.InDelta(t, 1500, inv["totalCpuTimeMs"], 0)
		})
	}
}

func stringOf(v any) string {
	s, _ := v.(string)

	return s
}
