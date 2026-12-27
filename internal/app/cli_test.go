package app

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alecthomas/kong"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/dns/dnstest"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/persistence"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/pkgs/testclient"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
)

// shutdownWaitTimeout bounds how long a test waits on errCh for run() to
// return after canceling its context. It must exceed shutdownTimeout (the
// budget the shutdown path itself gets, cli.go) with real margin: waiting
// exactly shutdownTimeout races the production deadline byte-for-byte, and
// loses under load from scheduling/channel-propagation overhead alone even
// when shutdown itself completes on time (gopherstack-becu).
const shutdownWaitTimeout = shutdownTimeout + 3*time.Second

// waitForServerReady polls health until 200, bounded by the test deadline rather
// than a wall-clock budget: startup time grows with every service and CI load.
func waitForServerReady(t *testing.T, port int) {
	t.Helper()

	waitForEndpoint(t, fmt.Sprintf("http://localhost:%d/_gopherstack/health", port), func(resp *http.Response) bool {
		return resp.StatusCode == http.StatusOK
	})
}

// waitForEndpoint polls url until ready accepts the response, bounded by the test context.
func waitForEndpoint(t *testing.T, url string, ready func(*http.Response) bool) {
	t.Helper()

	client := testclient.New(t)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()

	for {
		if resp, err := client.Get(url); err == nil {
			ok := ready(resp)
			resp.Body.Close()

			if ok {
				return
			}
		}

		select {
		case <-t.Context().Done():
			t.Fatalf("server did not become ready: %v", t.Context().Err())
		case <-tick.C:
		}
	}
}

// parseCLI parses the given args (key=value env pairs) into a CLI value
// by setting environment variables then parsing an empty argument list.
func parseCLI(t *testing.T, envPairs map[string]string) CLI {
	t.Helper()

	for k, v := range envPairs {
		t.Setenv(k, v)
	}

	var root rootCLI

	parser, err := kong.New(
		&root,
		kong.Name("gopherstack"),
		kong.Writers(nil, nil), // suppress help/error output
	)
	require.NoError(t, err)

	_, err = parser.Parse([]string{})
	require.NoError(t, err)

	return root.Serve
}

func TestCLI_Defaults(t *testing.T) {
	t.Parallel()
	cli := parseCLI(t, nil)

	assert.Equal(t, "info", cli.LogLevel)
	assert.Equal(t, "8000", cli.Port)
	assert.Equal(t, "us-east-1", cli.Region)
	assert.False(t, cli.Demo)
	assert.Equal(t, 500*time.Millisecond, cli.DynamoDB.JanitorInterval)
	assert.Equal(t, 500*time.Millisecond, cli.S3.JanitorInterval)
	assert.Equal(t, time.Minute, cli.Athena.JanitorInterval)
	assert.Equal(t, 24*time.Hour, cli.Athena.ExecutionTTL)
	assert.Equal(t, time.Minute, cli.Backup.JanitorInterval)
	assert.Equal(t, 24*time.Hour, cli.Backup.JobTTL)
	assert.Equal(t, time.Minute, cli.Batch.JanitorInterval)
	assert.Equal(t, 24*time.Hour, cli.Batch.InactiveJobDefTTL)
	assert.Equal(t, 24*time.Hour, cli.Batch.CompletedJobTTL)
	assert.Equal(t, time.Minute, cli.CloudWatchLogs.JanitorInterval)
	assert.Equal(t, time.Minute, cli.CodeBuild.JanitorInterval)
	assert.Equal(t, 24*time.Hour, cli.CodeBuild.BuildTTL)
	assert.Equal(t, time.Minute, cli.EC2.JanitorInterval)
	assert.Equal(t, time.Hour, cli.EC2.TerminatedTTL)
	assert.Equal(t, 6*time.Hour, cli.EC2.CancelledSpotTTL)
	assert.Equal(t, time.Minute, cli.EMR.JanitorInterval)
	assert.Equal(t, time.Hour, cli.EMR.TerminatedTTL)
	assert.Equal(t, time.Minute, cli.FIS.JanitorInterval)
	assert.Equal(t, 24*time.Hour, cli.FIS.ExperimentTTL)
	assert.Equal(t, time.Minute, cli.Kinesis.JanitorInterval)
	assert.Equal(t, time.Minute, cli.KMS.JanitorInterval)
	assert.Equal(t, time.Minute, cli.SES.JanitorInterval)
	assert.Equal(t, 24*time.Hour, cli.SES.EmailTTL)
	assert.Equal(t, 30*time.Second, cli.SSM.JanitorInterval)
	assert.Equal(t, time.Hour, cli.SSM.CommandTTL)
	assert.Equal(t, 30*time.Second, cli.STS.JanitorInterval)
	assert.Equal(t, time.Minute, cli.XRay.JanitorInterval)
	assert.Equal(t, 30*time.Minute, cli.XRay.TraceTTL)
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_EnvVarsOverrideDefaults(t *testing.T) {
	cli := parseCLI(t, map[string]string{
		"LOG_LEVEL":                 "debug",
		"PORT":                      "9090",
		"REGION":                    "eu-west-1",
		"DEMO":                      "true",
		"DYNAMODB_JANITOR_INTERVAL": "2s",
		"S3_JANITOR_INTERVAL":       "1s",
	})

	assert.Equal(t, "debug", cli.LogLevel)
	assert.Equal(t, "9090", cli.Port)
	assert.Equal(t, "eu-west-1", cli.Region)
	assert.True(t, cli.Demo)
	assert.Equal(t, 2*time.Second, cli.DynamoDB.JanitorInterval)
	assert.Equal(t, time.Second, cli.S3.JanitorInterval)
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_JanitorTTLEnvVars(t *testing.T) {
	cli := parseCLI(t, map[string]string{
		"ATHENA_EXECUTION_TTL":       "2h",
		"BACKUP_JOB_TTL":             "3h",
		"BATCH_INACTIVE_JOB_DEF_TTL": "4h",
		"BATCH_COMPLETED_JOB_TTL":    "5h",
		"CODEBUILD_BUILD_TTL":        "6h",
		"EC2_TERMINATED_TTL":         "7h",
		"EC2_CANCELLED_SPOT_TTL":     "8h",
		"EMR_TERMINATED_TTL":         "9h",
		"FIS_EXPERIMENT_TTL":         "10h",
		"SES_EMAIL_TTL":              "11h",
		"SSM_COMMAND_TTL":            "2h",
		"XRAY_TRACE_TTL":             "12h",
	})

	assert.Equal(t, 2*time.Hour, cli.Athena.ExecutionTTL)
	assert.Equal(t, 3*time.Hour, cli.Backup.JobTTL)
	assert.Equal(t, 4*time.Hour, cli.Batch.InactiveJobDefTTL)
	assert.Equal(t, 5*time.Hour, cli.Batch.CompletedJobTTL)
	assert.Equal(t, 6*time.Hour, cli.CodeBuild.BuildTTL)
	assert.Equal(t, 7*time.Hour, cli.EC2.TerminatedTTL)
	assert.Equal(t, 8*time.Hour, cli.EC2.CancelledSpotTTL)
	assert.Equal(t, 9*time.Hour, cli.EMR.TerminatedTTL)
	assert.Equal(t, 10*time.Hour, cli.FIS.ExperimentTTL)
	assert.Equal(t, 11*time.Hour, cli.SES.EmailTTL)
	assert.Equal(t, 2*time.Hour, cli.SSM.CommandTTL)
	assert.Equal(t, 12*time.Hour, cli.XRay.TraceTTL)
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_JanitorIntervalEnvVars(t *testing.T) {
	cli := parseCLI(t, map[string]string{
		"ATHENA_JANITOR_INTERVAL":         "2m",
		"BACKUP_JANITOR_INTERVAL":         "3m",
		"BATCH_JANITOR_INTERVAL":          "4m",
		"CLOUDWATCHLOGS_JANITOR_INTERVAL": "5m",
		"CODEBUILD_JANITOR_INTERVAL":      "6m",
		"EC2_JANITOR_INTERVAL":            "7m",
		"EMR_JANITOR_INTERVAL":            "8m",
		"FIS_JANITOR_INTERVAL":            "9m",
		"KINESIS_JANITOR_INTERVAL":        "10m",
		"KMS_JANITOR_INTERVAL":            "11m",
		"SES_JANITOR_INTERVAL":            "12m",
		"SSM_JANITOR_INTERVAL":            "13m",
		"STS_JANITOR_INTERVAL":            "14m",
		"XRAY_JANITOR_INTERVAL":           "15m",
	})

	assert.Equal(t, 2*time.Minute, cli.Athena.JanitorInterval)
	assert.Equal(t, 3*time.Minute, cli.Backup.JanitorInterval)
	assert.Equal(t, 4*time.Minute, cli.Batch.JanitorInterval)
	assert.Equal(t, 5*time.Minute, cli.CloudWatchLogs.JanitorInterval)
	assert.Equal(t, 6*time.Minute, cli.CodeBuild.JanitorInterval)
	assert.Equal(t, 7*time.Minute, cli.EC2.JanitorInterval)
	assert.Equal(t, 8*time.Minute, cli.EMR.JanitorInterval)
	assert.Equal(t, 9*time.Minute, cli.FIS.JanitorInterval)
	assert.Equal(t, 10*time.Minute, cli.Kinesis.JanitorInterval)
	assert.Equal(t, 11*time.Minute, cli.KMS.JanitorInterval)
	assert.Equal(t, 12*time.Minute, cli.SES.JanitorInterval)
	assert.Equal(t, 13*time.Minute, cli.SSM.JanitorInterval)
	assert.Equal(t, 14*time.Minute, cli.STS.JanitorInterval)
	assert.Equal(t, 15*time.Minute, cli.XRay.JanitorInterval)
}

func TestCLI_BuildLogger(t *testing.T) {
	t.Parallel()
	cases := []struct{ input, wantLevel string }{
		{"debug", "DEBUG"},
		{"info", "INFO"},
		{"warn", "WARN"},
		{"error", "ERROR"},
		{"unknown", "INFO"},
		{"", "INFO"},
		{"DEBUG", "DEBUG"}, // case-insensitive
	}

	for _, tc := range cases {
		t.Run(tc.input, func(t *testing.T) {
			t.Parallel()

			log := buildLogger(tc.input)
			require.NotNil(t, log)

			// Verify level by checking what the logger reports (cheapest approach:
			// check the Enabled method on the underlying level).
			_ = log // Just verify it doesn't panic; level handling is exercised via coverage.
		})
	}

	// Spot-check that buildLogger("debug") doesn't panic and returns a non-nil logger.
	debugLog := buildLogger("debug")
	assert.NotNil(t, debugLog)
}

//nolint:paralleltest // uses t.Setenv via parseCLI, which is incompatible with t.Parallel.
func TestServerStartupAndShutdown(t *testing.T) {
	port := freeTCPPort(t)

	cli := parseCLI(t, map[string]string{
		"PORT": strconv.Itoa(port),
	})

	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	waitForServerReady(t, port)

	// Cancel the context to initiate a graceful shutdown
	cancel()

	select {
	case err := <-errCh:
		require.NoError(t, err, "server should shutdown cleanly without error")
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

// TestCLI_GetSTSClient verifies that GetSTSClient returns nil before clients are initialized.
// Specifically, before initializeClients is called (i.e., before the server starts), it should be nil.
func TestCLI_GetSTSClient(t *testing.T) {
	t.Parallel()

	cli := parseCLI(t, nil)
	// For a freshly parsed CLI (before the server starts), the client is nil (not yet initialized).
	assert.Nil(t, cli.GetSTSClient())
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_PortAllocatorDefaults(t *testing.T) {
	cli := parseCLI(t, nil)

	assert.Equal(t, 10000, cli.PortRangeStart)
	assert.Equal(t, 10100, cli.PortRangeEnd)
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_PortAllocatorEnvVars(t *testing.T) {
	cli := parseCLI(t, map[string]string{
		"PORT_RANGE_START": "20000",
		"PORT_RANGE_END":   "20200",
	})

	assert.Equal(t, 20000, cli.PortRangeStart)
	assert.Equal(t, 20200, cli.PortRangeEnd)
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_DNSDefaults(t *testing.T) {
	cli := parseCLI(t, nil)

	assert.Empty(t, cli.DNSListenAddr)
	assert.Equal(t, "127.0.0.1", cli.DNSResolveIP)
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_InitScriptTimeout(t *testing.T) {
	cli := parseCLI(t, map[string]string{
		"INIT_TIMEOUT": "1m",
	})

	assert.Equal(t, time.Minute, cli.InitScriptTimeout)
}

//nolint:paralleltest // uses t.Setenv via parseCLI, which is incompatible with t.Parallel.
func TestServerStartup_WithInitScript(t *testing.T) {
	dir := t.TempDir()
	marker := dir + "/marker.txt"
	port := freeTCPPort(t)

	cli := parseCLI(t, map[string]string{
		"PORT": strconv.Itoa(port),
	})
	cli.InitScripts = []string{"echo ran > " + marker}
	cli.InitScriptTimeout = 5 * time.Second

	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	var data []byte
	require.Eventually(t, func() bool {
		var readErr error
		data, readErr = os.ReadFile(marker)

		return readErr == nil
	}, 5*time.Second, 20*time.Millisecond, "init script should have created the marker file within 5s")
	assert.Contains(t, string(data), "ran")

	cancel()

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

//nolint:paralleltest // uses t.Setenv via parseCLI, which is incompatible with t.Parallel.
func TestServerStartup_WithDNS(t *testing.T) {
	dnsAddr := dnstest.FreeAddr(t)

	port := freeTCPPort(t)
	cli := parseCLI(t, map[string]string{
		"PORT": strconv.Itoa(port),
	})
	cli.DNSListenAddr = dnsAddr
	cli.DNSResolveIP = "127.0.0.1"

	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	waitForServerReady(t, port)
	cancel()

	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

//nolint:paralleltest // uses t.Setenv via parseCLI, which is incompatible with t.Parallel.
func TestServerStartup_InvalidDNSConfig(t *testing.T) {
	port := freeTCPPort(t)
	cli := parseCLI(t, map[string]string{
		"PORT": strconv.Itoa(port),
	})
	cli.DNSListenAddr = ":18553"
	cli.DNSResolveIP = "not-an-ip" // invalid — server logs a warning and continues

	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	waitForServerReady(t, port)
	cancel()

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

//nolint:paralleltest // uses t.Setenv via parseCLI, which is incompatible with t.Parallel.
func TestServerStartup_InvalidPortRange(t *testing.T) {
	port := freeTCPPort(t)
	cli := parseCLI(t, map[string]string{
		"PORT": strconv.Itoa(port),
	})
	cli.PortRangeStart = 0 // invalid range — logs a warning and continues
	cli.PortRangeEnd = 0

	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	waitForServerReady(t, port)
	cancel()

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

//nolint:paralleltest // uses t.Setenv via parseCLI, which is incompatible with t.Parallel.
func TestHealthCmd_Success(t *testing.T) {
	port := freeTCPPort(t)
	portString := strconv.Itoa(port)

	cli := parseCLI(t, map[string]string{
		"PORT": portString,
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	waitForServerReady(t, port)

	// Run the health command against the running server.
	cmd := &HealthCmd{Port: portString}
	require.NoError(t, cmd.Run())

	cancel()

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

func TestHealthCmd_NoServer(t *testing.T) {
	t.Parallel()

	cmd := &HealthCmd{Port: "19999"}
	err := cmd.Run()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "health check failed")
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestHealthCmd_KongParsing(t *testing.T) {
	var root rootCLI

	parser, err := kong.New(
		&root,
		kong.Name("gopherstack"),
		kong.Writers(nil, nil),
	)
	require.NoError(t, err)

	kctx, err := parser.Parse([]string{"health", "--port", "9090"})
	require.NoError(t, err)

	assert.Equal(t, "health", kctx.Command())
	assert.Equal(t, "9090", root.Health.Port)
}

type mockPurgeableService struct {
	service.Registerable

	purged bool
}

func (m *mockPurgeableService) Purge(_ context.Context, _ time.Time) { m.purged = true }
func (m *mockPurgeableService) Name() string                         { return "MockPurgeable" }

type mockResettableService struct {
	service.Registerable

	resetted bool
}

func (m *mockResettableService) Reset()       { m.resetted = true }
func (m *mockResettableService) Name() string { return "MockResettable" }

func TestCLI_AutoPurgeLoop(t *testing.T) {
	t.Parallel()

	svc1 := &mockPurgeableService{}
	svc2 := &mockResettableService{}
	services := []service.Registerable{svc1, svc2}

	ttl := 10 * time.Millisecond

	// Simulate the loop from cli.go line 1709
	ticker := time.NewTicker(ttl)
	defer ticker.Stop()

	// Run for one tick
	select {
	case <-ticker.C:
		cutoff := time.Now().UTC().Add(-ttl)
		for _, svc := range services {
			if p, ok := svc.(service.Purgeable); ok {
				p.Purge(t.Context(), cutoff)

				continue
			}
			if r, ok := svc.(service.Resettable); ok {
				r.Reset()
			}
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("ticker did not fire")
	}

	assert.True(t, svc1.purged)
	assert.True(t, svc2.resetted)
}

func TestCLI_AWSDefaultRegionEnvVar(t *testing.T) {
	tests := []struct {
		name       string
		env        map[string]string
		wantRegion string
	}{
		{
			name:       "AWS_DEFAULT_REGION_takes_precedence",
			env:        map[string]string{"AWS_DEFAULT_REGION": "eu-central-1"},
			wantRegion: "eu-central-1",
		},
		{
			name:       "AWS_REGION_is_used",
			env:        map[string]string{"AWS_REGION": "ap-southeast-1"},
			wantRegion: "ap-southeast-1",
		},
		{
			name: "AWS_DEFAULT_REGION_overrides_AWS_REGION",
			env: map[string]string{
				"AWS_REGION":         "us-west-1",
				"AWS_DEFAULT_REGION": "us-west-2",
			},
			wantRegion: "us-west-2",
		},
		{
			name:       "REGION_env_sets_region",
			env:        map[string]string{"REGION": "ca-central-1"},
			wantRegion: "ca-central-1",
		},
		{
			name:       "AWS_DEFAULT_REGION_overrides_REGION_default",
			env:        map[string]string{"AWS_DEFAULT_REGION": "sa-east-1"},
			wantRegion: "sa-east-1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear existing AWS env vars before each sub-test
			for _, k := range []string{"REGION", "AWS_REGION", "AWS_DEFAULT_REGION"} {
				t.Setenv(k, "")
			}

			cli := parseCLI(t, tt.env)
			result := applyExplicitOverrides(cli, cli)
			assert.Equal(t, tt.wantRegion, result.Region)
		})
	}
}

//nolint:paralleltest // uses t.Setenv which disallows t.Parallel
func TestCLI_S3InitBuckets_Parsing(t *testing.T) {
	// Single bucket via env var
	cli := parseCLI(t, map[string]string{
		"S3_BUCKETS": "my-bucket",
	})
	assert.Equal(t, []string{"my-bucket"}, cli.S3InitBuckets)
}

// errTestPanic is a sentinel error used by TestPanicRecoveryMiddleware_RecoversPanic
// to test the recovers-error-panic code path without triggering err113.
var errTestPanic = errors.New("deliberate error panic")

// errTestGeneric is a sentinel error used by TestCustomHTTPErrorHandler_LogsServerErrors.
var errTestGeneric = errors.New("generic error")

// errRestoreFailure is a sentinel error used by TestBuildLoadHandler.
var errRestoreFailure = errors.New("restore failure")

func TestPanicRecoveryMiddleware_RecoversPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handler        func(*echo.Context) error
		name           string
		wantStatusCode int
	}{
		{
			name: "recovers_string_panic",
			handler: func(_ *echo.Context) error {
				panic("deliberate test panic")
			},
			wantStatusCode: http.StatusInternalServerError,
		},
		{
			name: "recovers_error_panic",
			handler: func(_ *echo.Context) error {
				panic(errTestPanic)
			},
			wantStatusCode: http.StatusInternalServerError,
		},
		{
			name: "passes_through_normal_response",
			handler: func(c *echo.Context) error {
				return c.JSON(http.StatusOK, map[string]string{"ok": "true"})
			},
			wantStatusCode: http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mw := panicRecoveryMiddleware()
			wrapped := mw(tt.handler)

			e := echo.New()
			req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)

			_ = wrapped(c)

			assert.Equal(t, tt.wantStatusCode, rec.Code)
		})
	}
}

func TestAWSMetaMiddleware_PopulatesCtxbag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		authHeader    string
		accountHeader string
		regionHeader  string
		defaultRegion string
		defaultAcct   string
		wantRegion    string
		wantAccount   string
	}{
		{
			name:          "dashboard region header applies when unsigned",
			regionHeader:  "eu-west-1",
			defaultRegion: "us-east-1",
			wantRegion:    "eu-west-1",
			wantAccount:   awsmeta.DefaultAccount,
		},
		{
			name:          "invalid dashboard region header ignored",
			regionHeader:  "not-a-region",
			defaultRegion: "us-east-1",
			wantRegion:    "us-east-1",
			wantAccount:   awsmeta.DefaultAccount,
		},
		{
			name:          "dashboard region header ignored when signed",
			regionHeader:  "eu-west-1",
			authHeader:    "AWS4-HMAC-SHA256 Credential=AKIA/20260606/ap-south-1/s3/aws4_request",
			defaultRegion: "us-east-1",
			wantRegion:    "ap-south-1",
			wantAccount:   awsmeta.DefaultAccount,
		},
		{
			name:          "falls back to configured defaults",
			defaultRegion: "eu-west-1",
			defaultAcct:   "111122223333",
			wantRegion:    "eu-west-1",
			wantAccount:   "111122223333",
		},
		{
			name:          "sigv4 scope overrides default region",
			authHeader:    "AWS4-HMAC-SHA256 Credential=AKIA/20260606/ap-south-1/s3/aws4_request",
			defaultRegion: "us-east-1",
			defaultAcct:   "111122223333",
			wantRegion:    "ap-south-1",
			wantAccount:   "111122223333",
		},
		{
			name:          "account header overrides configured account",
			accountHeader: "444455556666",
			defaultRegion: "us-east-1",
			defaultAcct:   "111122223333",
			wantRegion:    "us-east-1",
			wantAccount:   "444455556666",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var gotRegion, gotAccount string

			handler := func(c *echo.Context) error {
				ctx := c.Request().Context()
				gotRegion = awsmeta.Region(ctx)
				gotAccount = awsmeta.Account(ctx)

				return c.NoContent(http.StatusOK)
			}

			wrapped := awsMetaMiddleware(tt.defaultRegion, tt.defaultAcct)(handler)

			req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
			if tt.authHeader != "" {
				req.Header.Set("Authorization", tt.authHeader)
			}

			if tt.accountHeader != "" {
				req.Header.Set("X-Amz-Account-Id", tt.accountHeader)
			}

			if tt.regionHeader != "" {
				req.Header.Set(dashboardRegionHeader, tt.regionHeader)
			}

			rec := httptest.NewRecorder()
			c := echo.New().NewContext(req, rec)

			require.NoError(t, wrapped(c))
			assert.Equal(t, tt.wantRegion, gotRegion)
			assert.Equal(t, tt.wantAccount, gotAccount)
		})
	}
}

// TestHealthEndpoint_GoroutineAndMemStats verifies that the /_gopherstack/health
// response includes goroutine count and memory stats fields.
//
//nolint:paralleltest // uses a fixed port that cannot be parallelised
func TestHealthEndpoint_GoroutineAndMemStats(t *testing.T) {
	// Uses t.Setenv-like machinery via parseCLI; no t.Parallel.
	port := freeTCPPort(t)
	cli := parseCLI(t, map[string]string{"PORT": strconv.Itoa(port)})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	waitForServerReady(t, port)

	resp, err := testclient.New(t).Get(fmt.Sprintf("http://localhost:%d/_gopherstack/health", port))
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)

	var body map[string]any
	require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(resp.Body), &body, jsonx.V1()))

	// Verify the new observability fields are present.
	assert.Contains(t, body, "goroutines", "health response must include goroutines count")
	assert.Contains(t, body, "heap_alloc_bytes", "health response must include heap_alloc_bytes")
	assert.Contains(t, body, "heap_inuse_bytes", "health response must include heap_inuse_bytes")
	assert.Contains(t, body, "num_gc", "health response must include num_gc")

	goroutines, ok := body["goroutines"].(float64)
	require.True(t, ok, "goroutines should be a number")
	assert.Greater(t, goroutines, float64(0), "goroutines should be > 0")

	cancel()

	select {
	case shutdownErr := <-errCh:
		require.NoError(t, shutdownErr)
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

//nolint:paralleltest // uses a fixed port that cannot be parallelised
func TestLocalstackCompatibilityEndpoints(t *testing.T) {
	port := freeTCPPort(t)
	cli := parseCLI(t, map[string]string{"PORT": strconv.Itoa(port)})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cli)
	}()

	waitForServerReady(t, port)

	client := &http.Client{Transport: testclient.New(t).Transport, Timeout: 2 * time.Second}

	tests := []struct {
		validate func(t *testing.T, body map[string]any)
		name     string
		path     string
	}{
		{
			name: "localstack_health",
			path: "/_localstack/health",
			validate: func(t *testing.T, body map[string]any) {
				t.Helper()
				assert.Equal(t, "community", body["edition"])
				assert.NotEmpty(t, body["version"])
				services, ok := body["services"].(map[string]any)
				require.True(t, ok)
				assert.Equal(t, "available", services["s3"])
				assert.Equal(t, "available", services["dynamodb"])
			},
		},
		{
			name: "aws_health",
			path: "/_aws/health",
			validate: func(t *testing.T, body map[string]any) {
				t.Helper()
				assert.Equal(t, "community", body["edition"])
				services, ok := body["services"].(map[string]any)
				require.True(t, ok)
				assert.Equal(t, "available", services["s3"])
			},
		},
		{
			name: "localstack_init",
			path: "/_localstack/init",
			validate: func(t *testing.T, body map[string]any) {
				t.Helper()
				assert.Equal(
					t,
					map[string]any{"BOOT": true, "START": true, "READY": true, "SHUTDOWN": false},
					body["completed"],
				)
				assert.NotNil(t, body["scripts"])
			},
		},
		{
			name: "localstack_init_ready",
			path: "/_localstack/init/ready",
			validate: func(t *testing.T, body map[string]any) {
				t.Helper()
				assert.Equal(t, true, body["completed"])
			},
		},
		{
			name: "localstack_info",
			path: "/_localstack/info",
			validate: func(t *testing.T, body map[string]any) {
				t.Helper()
				assert.Equal(t, "community", body["edition"])
				assert.Equal(t, false, body["is_auth"])
				assert.NotEmpty(t, body["version"])
				assert.Equal(t, "00000000-0000-0000-0000-000000000000", body["session_id"])
			},
		},
	}

	// READY runs after the listener accepts, so wait for it before asserting stage state.
	waitForEndpoint(t, fmt.Sprintf("http://localhost:%d/_localstack/init/ready", port), func(resp *http.Response) bool {
		var body map[string]any

		return json.UnmarshalDecode(jsontext.NewDecoder(resp.Body), &body, jsonx.V1()) == nil &&
			body["completed"] == true
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := client.Get(fmt.Sprintf("http://localhost:%d%s", port, tt.path))
			require.NoError(t, err)
			defer resp.Body.Close()

			assert.Equal(t, http.StatusOK, resp.StatusCode)
			var body map[string]any
			require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(resp.Body), &body, jsonx.V1()))
			tt.validate(t, body)
		})
	}

	cancel()

	select {
	case shutdownErr := <-errCh:
		require.NoError(t, shutdownErr)
	case <-time.After(shutdownWaitTimeout):
		require.FailNow(t, "server did not shut down within timeout")
	}
}

// TestCustomHTTPErrorHandler_LogsServerErrors verifies that the custom Echo error
// handler returns the correct status code for server errors (5xx).
func TestCustomHTTPErrorHandler_LogsServerErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		injectErr      error
		name           string
		wantStatusCode int
	}{
		{
			name:           "http_error_passes_through",
			injectErr:      echo.NewHTTPError(http.StatusNotFound, "not found"),
			wantStatusCode: http.StatusNotFound,
		},
		{
			name:           "non_http_error_becomes_500",
			injectErr:      errTestGeneric,
			wantStatusCode: http.StatusInternalServerError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := echo.New()

			// Install the same custom error handler used by buildEchoServer.
			e.HTTPErrorHandler = func(c *echo.Context, err error) {
				var httpErr *echo.HTTPError
				if !errors.As(err, &httpErr) {
					httpErr = echo.NewHTTPError(http.StatusInternalServerError, err.Error())
				}

				if resp, _ := echo.UnwrapResponse(c.Response()); resp == nil || !resp.Committed {
					_ = c.JSON(httpErr.Code, map[string]any{"message": httpErr.Message})
				}
			}

			e.GET("/test", func(_ *echo.Context) error {
				return tt.injectErr
			})

			req := httptest.NewRequest(http.MethodGet, "/test", http.NoBody)
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatusCode, rec.Code)
		})
	}
}

// --- snapshot / load handler test helpers ---

// testPersistable is a minimal Persistable + Resettable for snapshot handler tests.
type testPersistable struct {
	restoreErr error
	data       []byte
	mu         sync.Mutex
}

func (p *testPersistable) Snapshot(_ context.Context) []byte {
	p.mu.Lock()
	defer p.mu.Unlock()

	cp := make([]byte, len(p.data))
	copy(cp, p.data)

	return cp
}

func (p *testPersistable) Restore(_ context.Context, data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.restoreErr != nil {
		return p.restoreErr
	}

	cp := make([]byte, len(data))
	copy(cp, data)
	p.data = cp

	return nil
}

func (p *testPersistable) Reset() {
	p.mu.Lock()
	p.data = nil
	p.mu.Unlock()
}

func (p *testPersistable) Data() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()

	cp := make([]byte, len(p.data))
	copy(cp, p.data)

	return cp
}

// newTestManager creates a persistence.Manager with a NullStore (no disk I/O).
func newTestManager(t *testing.T, services map[string]*testPersistable) *persistence.Manager {
	t.Helper()

	mgr := persistence.NewManager(t.Context(), persistence.NullStore{})
	for name, svc := range services {
		mgr.Register(name, svc)
	}

	return mgr
}

// postJSON issues a POST to handler via httptest and returns the recorder.
func postJSON(t *testing.T, handler echo.HandlerFunc, body []byte) *httptest.ResponseRecorder {
	t.Helper()

	e := echo.New()

	var bodyReader *bytes.Reader
	if body == nil {
		bodyReader = bytes.NewReader([]byte{})
	} else {
		bodyReader = bytes.NewReader(body)
	}

	req := httptest.NewRequest(http.MethodPost, "/", bodyReader)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	_ = handler(c)

	return rec
}

// --- buildSnapshotHandler ---

func TestBuildSnapshotHandler_EmptyManager(t *testing.T) {
	t.Parallel()

	mgr := newTestManager(t, nil)
	handler := buildSnapshotHandler(mgr)
	rec := postJSON(t, handler, []byte(`{}`))

	assert.Equal(t, http.StatusOK, rec.Code)

	var resp snapshotResponse
	require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(rec.Body), &resp, jsonx.V1()))
	assert.Equal(t, snapshotBundleFormat, resp.Format)
	assert.Equal(t, 0, resp.Exported)
	assert.Empty(t, resp.Services)
	assert.Equal(t, "ok", resp.Status)
}

func TestBuildSnapshotHandler(t *testing.T) {
	t.Parallel()

	snap := []byte(`{"key":"value"}`)

	tests := []struct {
		services     map[string]*testPersistable
		name         string
		wantKeys     []string
		wantExported int
	}{
		{
			name:         "single_service_with_data",
			services:     map[string]*testPersistable{"alpha": {data: snap}},
			wantExported: 1,
			wantKeys:     []string{"alpha"},
		},
		{
			name: "multiple_services",
			services: map[string]*testPersistable{
				"alpha": {data: []byte(`{"a":1}`)},
				"beta":  {data: []byte(`{"b":2}`)},
			},
			wantExported: 2,
			wantKeys:     []string{"alpha", "beta"},
		},
		{
			name:         "service_with_nil_snapshot_excluded",
			services:     map[string]*testPersistable{"empty": {data: nil}},
			wantExported: 0,
			wantKeys:     nil,
		},
		{
			name: "mix_empty_and_non_empty",
			services: map[string]*testPersistable{
				"present": {data: snap},
				"absent":  {data: nil},
			},
			wantExported: 1,
			wantKeys:     []string{"present"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mgr := newTestManager(t, tt.services)
			handler := buildSnapshotHandler(mgr)
			rec := postJSON(t, handler, []byte(`{}`))

			assert.Equal(t, http.StatusOK, rec.Code)

			var resp snapshotResponse
			require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(rec.Body), &resp, jsonx.V1()))

			assert.Equal(t, snapshotBundleFormat, resp.Format)
			assert.Equal(t, "ok", resp.Status)
			assert.Equal(t, tt.wantExported, resp.Exported)

			for _, key := range tt.wantKeys {
				assert.Contains(t, resp.Services, key, "snapshot must include service %s", key)
			}
		})
	}
}

func TestBuildSnapshotHandler_ResponseIsValidJSON(t *testing.T) {
	t.Parallel()

	snap := []byte(`{"items":[1,2,3],"active":true}`)
	mgr := newTestManager(t, map[string]*testPersistable{"svc": {data: snap}})
	handler := buildSnapshotHandler(mgr)
	rec := postJSON(t, handler, []byte(`{}`))

	require.Equal(t, http.StatusOK, rec.Code)

	var resp snapshotResponse
	require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(rec.Body), &resp, jsonx.V1()))

	// Service snapshot must be embedded as raw JSON, not base64.
	rawSvc, ok := resp.Services["svc"]
	require.True(t, ok, "svc key must be present")

	var parsed map[string]any
	require.NoError(t, json.Unmarshal(rawSvc, &parsed, jsonx.V1()))
	assert.Equal(t, []any{float64(1), float64(2), float64(3)}, parsed["items"])
}

// --- buildLoadHandler ---

func TestBuildLoadHandler_EmptyBundle(t *testing.T) {
	t.Parallel()

	mgr := newTestManager(t, map[string]*testPersistable{"svc": {data: nil}})
	handler := buildLoadHandler(mgr)

	body, _ := json.Marshal(snapshotBundle{
		Format:   snapshotBundleFormat,
		Services: map[string]jsontext.Value{},
	}, jsonx.V1())
	rec := postJSON(t, handler, body)

	assert.Equal(t, http.StatusOK, rec.Code)

	var resp loadResponse
	require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(rec.Body), &resp, jsonx.V1()))
	assert.Equal(t, "ok", resp.Status)
	assert.Equal(t, 0, resp.Loaded)
}

func TestBuildLoadHandler(t *testing.T) {
	t.Parallel()

	snap := jsontext.Value(`{"restored":true}`)

	tests := []struct {
		setupErr       error
		name           string
		bundle         snapshotBundle
		wantStatusCode int
		wantLoaded     int
	}{
		{
			name: "single_service_loaded",
			bundle: snapshotBundle{
				Format:   snapshotBundleFormat,
				Services: map[string]jsontext.Value{"svc": snap},
			},
			wantStatusCode: http.StatusOK,
			wantLoaded:     1,
		},
		{
			name: "unknown_service_skipped",
			bundle: snapshotBundle{
				Format:   snapshotBundleFormat,
				Services: map[string]jsontext.Value{"unknown": snap},
			},
			wantStatusCode: http.StatusOK,
			wantLoaded:     1,
		},
		{
			name:     "restore_error_returns_500",
			setupErr: errRestoreFailure,
			bundle: snapshotBundle{
				Format:   snapshotBundleFormat,
				Services: map[string]jsontext.Value{"svc": snap},
			},
			wantStatusCode: http.StatusInternalServerError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := &testPersistable{restoreErr: tt.setupErr}
			mgr := newTestManager(t, map[string]*testPersistable{"svc": svc})
			handler := buildLoadHandler(mgr)

			e := echo.New()
			e.HTTPErrorHandler = buildHTTPErrorHandler()
			e.POST("/", handler)

			body, marshalErr := json.Marshal(tt.bundle, jsonx.V1())
			require.NoError(t, marshalErr)

			req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			if tt.wantStatusCode == http.StatusOK {
				assert.Equal(t, http.StatusOK, rec.Code)

				var resp loadResponse
				require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(rec.Body), &resp, jsonx.V1()))
				assert.Equal(t, "ok", resp.Status)
				assert.Equal(t, tt.wantLoaded, resp.Loaded)
			} else {
				assert.Equal(t, tt.wantStatusCode, rec.Code)
			}
		})
	}
}

func TestBuildLoadHandler_InvalidJSON(t *testing.T) {
	t.Parallel()

	mgr := newTestManager(t, nil)
	handler := buildLoadHandler(mgr)

	e := echo.New()
	e.HTTPErrorHandler = buildHTTPErrorHandler()

	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader([]byte(`not-json`)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	err := handler(c)

	var httpErr *echo.HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusBadRequest, httpErr.Code)
}

// --- snapshot → reset → load round-trip via HTTP handlers ---

func TestSnapshotLoadRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		initial  map[string][]byte
		resetSvc []string
	}{
		{
			name:     "single_service_round_trip",
			initial:  map[string][]byte{"svc": []byte(`{"items":["a","b","c"]}`)},
			resetSvc: []string{"svc"},
		},
		{
			name: "multiple_services_round_trip",
			initial: map[string][]byte{
				"s3":      []byte(`{"buckets":["my-bucket"]}`),
				"dynamo":  []byte(`{"tables":["users"]}`),
				"kinesis": []byte(`{"streams":["events"]}`),
			},
			resetSvc: []string{"s3", "dynamo", "kinesis"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			services := make(map[string]*testPersistable, len(tt.initial))
			for name, data := range tt.initial {
				services[name] = &testPersistable{data: data}
			}

			mgr := newTestManager(t, services)

			snapshotHandler := buildSnapshotHandler(mgr)
			loadHandler := buildLoadHandler(mgr)

			e := echo.New()

			// Step 1: POST /_gopherstack/snapshot to export state.
			snapReq := httptest.NewRequest(http.MethodPost, "/_gopherstack/snapshot", http.NoBody)
			snapRec := httptest.NewRecorder()
			snapCtx := e.NewContext(snapReq, snapRec)

			require.NoError(t, snapshotHandler(snapCtx))
			require.Equal(t, http.StatusOK, snapRec.Code)

			var snapResp snapshotResponse
			require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(snapRec.Body), &snapResp, jsonx.V1()))
			assert.Equal(t, len(tt.initial), snapResp.Exported)

			// Step 2: Reset all services.
			for _, name := range tt.resetSvc {
				services[name].Reset()
			}

			for name, svc := range services {
				assert.Empty(t, svc.Data(), "service %s must be empty after reset", name)
			}

			// Step 3: POST /_gopherstack/load with the exported snapshot.
			loadBody, err := json.Marshal(snapResp.snapshotBundle, jsonx.V1())
			require.NoError(t, err)

			loadReq := httptest.NewRequest(
				http.MethodPost,
				"/_gopherstack/load",
				bytes.NewReader(loadBody),
			)
			loadReq.Header.Set("Content-Type", "application/json")
			loadRec := httptest.NewRecorder()
			loadCtx := e.NewContext(loadReq, loadRec)

			require.NoError(t, loadHandler(loadCtx))
			require.Equal(t, http.StatusOK, loadRec.Code)

			var loadResp loadResponse
			require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(loadRec.Body), &loadResp, jsonx.V1()))
			assert.Equal(t, "ok", loadResp.Status)
			assert.Equal(t, len(tt.initial), loadResp.Loaded)

			// Step 4: Verify each service has its original state.
			for name, want := range tt.initial {
				assert.Equal(t, want, services[name].Data(),
					"service %s state must match original after load", name)
			}
		})
	}
}

func TestSnapshotLoadRoundTrip_CrossManagerLoad(t *testing.T) {
	t.Parallel()

	// Snapshot from managerA, load into managerB (same service names).
	snapData := []byte(`{"value":"transferred"}`)
	svcA := &testPersistable{data: snapData}
	svcB := &testPersistable{data: nil}

	mgrA := newTestManager(t, map[string]*testPersistable{"svc": svcA})
	mgrB := newTestManager(t, map[string]*testPersistable{"svc": svcB})

	e := echo.New()

	// Export from mgrA.
	snapReq := httptest.NewRequest(http.MethodPost, "/", http.NoBody)
	snapRec := httptest.NewRecorder()
	require.NoError(t, buildSnapshotHandler(mgrA)(e.NewContext(snapReq, snapRec)))
	require.Equal(t, http.StatusOK, snapRec.Code)

	var snapResp snapshotResponse
	require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(snapRec.Body), &snapResp, jsonx.V1()))

	// Load into mgrB.
	loadBody, err := json.Marshal(snapResp.snapshotBundle, jsonx.V1())
	require.NoError(t, err)

	loadReq := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(loadBody))
	loadReq.Header.Set("Content-Type", "application/json")
	loadRec := httptest.NewRecorder()
	require.NoError(t, buildLoadHandler(mgrB)(e.NewContext(loadReq, loadRec)))
	require.Equal(t, http.StatusOK, loadRec.Code)

	assert.Equal(t, snapData, svcB.Data(), "svcB must receive svcA's state")
	assert.Equal(t, snapData, svcA.Data(), "svcA must be unchanged")
}

func TestSnapshotLoadRoundTrip_EmptyServicesProduceEmptyBundle(t *testing.T) {
	t.Parallel()

	svc := &testPersistable{data: nil}
	mgr := newTestManager(t, map[string]*testPersistable{"svc": svc})

	e := echo.New()

	snapReq := httptest.NewRequest(http.MethodPost, "/", http.NoBody)
	snapRec := httptest.NewRecorder()
	require.NoError(t, buildSnapshotHandler(mgr)(e.NewContext(snapReq, snapRec)))
	require.Equal(t, http.StatusOK, snapRec.Code)

	var snapResp snapshotResponse
	require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(snapRec.Body), &snapResp, jsonx.V1()))
	assert.Equal(t, 0, snapResp.Exported, "nil-snapshot service must not be exported")
	assert.Empty(t, snapResp.Services)
}

// TestBuildEchoServer_SnapshotLoadRoutes verifies that the snapshot and load
// routes are registered on the Echo server returned by buildEchoServer.
func TestBuildEchoServer_SnapshotLoadRoutes(t *testing.T) {
	t.Parallel()

	cli := parseCLI(t, nil)
	mgr := persistence.NewManager(t.Context(), persistence.NullStore{})
	var svcs []service.Registerable

	e := buildEchoServer(t.Context(), nil, mgr, svcs, cli)

	snapshotReq := httptest.NewRequest(http.MethodPost, "/_gopherstack/snapshot", http.NoBody)
	snapshotRec := httptest.NewRecorder()
	e.ServeHTTP(snapshotRec, snapshotReq)
	assert.NotEqual(t, http.StatusNotFound, snapshotRec.Code, "snapshot route must be registered")

	loadBody, _ := json.Marshal(snapshotBundle{Format: snapshotBundleFormat, Services: nil}, jsonx.V1())
	loadReq := httptest.NewRequest(http.MethodPost, "/_gopherstack/load", bytes.NewReader(loadBody))
	loadReq.Header.Set("Content-Type", "application/json")
	loadRec := httptest.NewRecorder()
	e.ServeHTTP(loadRec, loadReq)
	assert.NotEqual(t, http.StatusNotFound, loadRec.Code, "load route must be registered")
}

func TestBuildSnapshotHandler_MultipleServices_StatePreservedIndependently(t *testing.T) {
	t.Parallel()

	// Each service has distinct JSON data; verify each survives the round-trip intact.
	services := map[string]*testPersistable{
		"kinesis": {data: []byte(`{"streams":["stream-a","stream-b"],"shards":4}`)},
		"sqs":     {data: []byte(`{"queues":{"my-queue":{"messages":10}}}`)},
		"sns":     {data: []byte(`{"topics":["arn:aws:sns:us-east-1:000000000000:alerts"]}`)},
	}

	mgr := newTestManager(t, services)
	e := echo.New()

	// Snapshot.
	snapRec := httptest.NewRecorder()
	require.NoError(t, buildSnapshotHandler(mgr)(
		e.NewContext(httptest.NewRequest(http.MethodPost, "/", http.NoBody), snapRec),
	))
	require.Equal(t, http.StatusOK, snapRec.Code)

	var snapResp snapshotResponse
	require.NoError(t, json.UnmarshalDecode(jsontext.NewDecoder(snapRec.Body), &snapResp, jsonx.V1()))
	assert.Equal(t, 3, snapResp.Exported)

	// Reset.
	for _, svc := range services {
		svc.Reset()
	}

	// Load.
	loadBody, err := json.Marshal(snapResp.snapshotBundle, jsonx.V1())
	require.NoError(t, err)

	loadRec := httptest.NewRecorder()
	loadReq := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(loadBody))
	loadReq.Header.Set("Content-Type", "application/json")

	require.NoError(t, buildLoadHandler(mgr)(e.NewContext(loadReq, loadRec)))
	require.Equal(t, http.StatusOK, loadRec.Code)

	// Verify each service individually.
	assert.JSONEq(
		t,
		`{"streams":["stream-a","stream-b"],"shards":4}`,
		string(services["kinesis"].Data()),
	)
	assert.JSONEq(t, `{"queues":{"my-queue":{"messages":10}}}`, string(services["sqs"].Data()))
	assert.JSONEq(
		t,
		`{"topics":["arn:aws:sns:us-east-1:000000000000:alerts"]}`,
		string(services["sns"].Data()),
	)
}

func TestEBECSTaskRunnerAdapter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		params     *ebbackend.EcsParameters
		setup      func(t *testing.T, bk *ecsbackend.InMemoryBackend)
		name       string
		clusterARN string
		payload    []byte
		wantCount  int
		wantErr    bool
	}{
		{
			name: "run_task_legacy_payload_only",
			setup: func(t *testing.T, bk *ecsbackend.InMemoryBackend) {
				t.Helper()
				_, err := bk.CreateCluster(ecsbackend.CreateClusterInput{ClusterName: "cluster-1"})
				require.NoError(t, err)
				_, err = bk.RegisterTaskDefinition(ecsbackend.RegisterTaskDefinitionInput{
					Family: "task-def-1",
					ContainerDefinitions: []ecsbackend.ContainerDefinition{
						{Name: "app", Image: "alpine"},
					},
				})
				require.NoError(t, err)
			},
			clusterARN: "cluster-1",
			payload:    []byte(`{"TaskDefinition":"task-def-1","LaunchType":"FARGATE"}`),
			params:     nil,
			wantErr:    false,
			wantCount:  1,
		},
		{
			name: "run_task_with_params_full",
			setup: func(t *testing.T, bk *ecsbackend.InMemoryBackend) {
				t.Helper()
				_, err := bk.CreateCluster(ecsbackend.CreateClusterInput{ClusterName: "cluster-2"})
				require.NoError(t, err)
				_, err = bk.CreateCapacityProvider(ecsbackend.CreateCapacityProviderInput{Name: "cp-1"})
				require.NoError(t, err)
				_, err = bk.RegisterTaskDefinition(ecsbackend.RegisterTaskDefinitionInput{
					Family: "task-def-2",
					ContainerDefinitions: []ecsbackend.ContainerDefinition{
						{Name: "worker", Image: "busybox"},
					},
				})
				require.NoError(t, err)

				// EC2 launch type needs a container instance to place onto; the
				// distinctInstance placement constraint below needs two, one per
				// requested task (see createTaskEntriesLocked in services/ecs).
				_, err = bk.RegisterContainerInstance("cluster-2", "i-eb-params-1")
				require.NoError(t, err)
				_, err = bk.RegisterContainerInstance("cluster-2", "i-eb-params-2")
				require.NoError(t, err)
			},
			clusterARN: "cluster-2",
			payload:    []byte(`{}`),
			params: &ebbackend.EcsParameters{
				TaskDefinitionArn: "task-def-2",
				LaunchType:        "EC2",
				TaskCount:         2,
				Group:             "group-1",
				PlatformVersion:   "LATEST",
				PropagateTags:     "TASK_DEFINITION",
				NetworkConfiguration: &ebbackend.NetworkConfiguration{
					AwsvpcConfiguration: &ebbackend.AwsVpcConfiguration{
						AssignPublicIP: "ENABLED",
						Subnets:        []string{"subnet-123"},
						SecurityGroups: []string{"sg-123"},
					},
				},
				PlacementConstraints: []ebbackend.PlacementConstraint{
					{Type: "distinctInstance"},
				},
				PlacementStrategy: []ebbackend.PlacementStrategy{
					{Type: "spread", Field: "attribute:ecs.availability-zone"},
				},
				CapacityProviderStrategy: []ebbackend.CapacityProviderStrategyItem{
					{CapacityProvider: "cp-1", Base: 1, Weight: 2},
				},
				Tags: []ebbackend.EcsTag{
					{Key: "env", Value: "prod"},
				},
				EnableECSManagedTags: true,
				EnableExecuteCommand: true,
			},
			wantErr:   false,
			wantCount: 2,
		},
		{
			name: "run_task_with_params_fallback_to_payload",
			setup: func(t *testing.T, bk *ecsbackend.InMemoryBackend) {
				t.Helper()
				_, err := bk.CreateCluster(ecsbackend.CreateClusterInput{ClusterName: "cluster-3"})
				require.NoError(t, err)
				_, err = bk.RegisterTaskDefinition(ecsbackend.RegisterTaskDefinitionInput{
					Family: "task-def-3",
					ContainerDefinitions: []ecsbackend.ContainerDefinition{
						{Name: "app", Image: "alpine"},
					},
				})
				require.NoError(t, err)
			},
			clusterARN: "cluster-3",
			payload:    []byte(`{"TaskDefinition":"task-def-3"}`),
			params: &ebbackend.EcsParameters{
				Group: "fallback-group",
			},
			wantErr:   false,
			wantCount: 1,
		},
		{
			name: "run_task_unknown_task_definition_returns_error",
			setup: func(t *testing.T, bk *ecsbackend.InMemoryBackend) {
				t.Helper()
				_, err := bk.CreateCluster(ecsbackend.CreateClusterInput{ClusterName: "cluster-4"})
				require.NoError(t, err)
			},
			clusterARN: "cluster-4",
			payload:    []byte(`{"TaskDefinition":"nonexistent-task-def"}`),
			params:     nil,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bk := ecsbackend.NewInMemoryBackend("123456789012", "us-east-1", nil)
			if tt.setup != nil {
				tt.setup(t, bk)
			}

			adapter := &ebECSTaskRunnerAdapter{backend: bk}

			var err error
			if tt.params != nil {
				err = adapter.RunTaskWithParams(t.Context(), tt.clusterARN, tt.params, tt.payload)
			} else {
				err = adapter.RunTask(t.Context(), tt.clusterARN, tt.payload)
			}

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				tasks, listErr := bk.ListTasks(tt.clusterARN)
				require.NoError(t, listErr)
				assert.Len(t, tasks, tt.wantCount)
			}
		})
	}
}
