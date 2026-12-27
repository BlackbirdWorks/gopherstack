package lambda

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/lockmetrics"
	"github.com/blackbirdworks/gopherstack/pkgs/portalloc/portalloctest"
)

var errExecFormat = errors.New("exec format error")

func TestPlatformForArchitectures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  string
		archs []string
	}{
		{name: "unset", want: "linux/amd64"},
		{name: "x86_64", archs: []string{"x86_64"}, want: "linux/amd64"},
		{name: "arm64", archs: []string{"arm64"}, want: "linux/arm64"},
		{name: "unknown", archs: []string{"riscv"}, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, platformForArchitectures(tt.archs))
		})
	}
}

func TestStartContainer_PlatformReachesRuntime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		pkg      string
		want     string
		archs    []string
		delivers bool
	}{
		{name: "zip arm64", pkg: PackageTypeZip, archs: []string{"arm64"}, want: "linux/arm64"},
		{name: "zip x86", pkg: PackageTypeZip, archs: []string{"x86_64"}, want: "linux/amd64"},
		{name: "zip default", pkg: PackageTypeZip, want: "linux/amd64"},
		{name: "image arm64", pkg: PackageTypeImage, archs: []string{"arm64"}, want: "linux/arm64"},
		{name: "archive arm64", pkg: PackageTypeZip, archs: []string{"arm64"}, want: "linux/arm64", delivers: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &archiveRuntime{delivers: tt.delivers}
			b := NewInMemoryBackend(rt, nil, DefaultSettings(), "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			fn := &FunctionConfiguration{
				FunctionName: "fn", PackageType: tt.pkg, Runtime: "provided.al2023", MemorySize: 128,
				Architectures: tt.archs, ZipData: archiveZip(t), ImageURI: "repo/img:1",
			}

			zipDir, layerDirs, _, err := b.startContainer(t.Context(), fn, nil, nil)
			require.NoError(t, err)

			t.Cleanup(func() {
				_ = os.RemoveAll(zipDir)

				for _, d := range layerDirs {
					_ = os.RemoveAll(d)
				}
			})

			require.Len(t, rt.specs, 1)
			assert.Equal(t, tt.want, rt.specs[0].Platform)
		})
	}
}

func TestArchitectureStartError(t *testing.T) {
	t.Parallel()

	rejected := errors.Join(container.ErrPlatformUnsupported, errExecFormat)

	arm := &FunctionConfiguration{Architectures: []string{"arm64"}}

	require.ErrorContains(
		t, architectureStartError(arm, rejected), "architecture arm64 (linux/arm64) cannot run on this host",
	)
	require.ErrorIs(t, architectureStartError(arm, rejected), container.ErrPlatformUnsupported)
	assert.Equal(t, errBoom, architectureStartError(arm, errBoom))
}

type exitedRuntime struct {
	archiveRuntime
	code int
}

func (r *exitedRuntime) StopAndRemove(context.Context, string) error { return nil }

func (r *exitedRuntime) WaitExit(_ context.Context, _ string) (int, error) { return r.code, nil }

func TestInvoke_ContainerExitFailsFast(t *testing.T) {
	t.Parallel()

	rt := &exitedRuntime{code: 3}
	b := NewInMemoryBackend(rt, portalloctest.New(t, 10), DefaultSettings(), "000000000000", "us-east-1")
	t.Cleanup(func() { b.Close(context.Background()) })

	require.NoError(t, b.CreateFunction(&FunctionConfiguration{
		FunctionName: "fn", FunctionArn: "arn:aws:lambda:us-east-1:000000000000:function:fn",
		PackageType: PackageTypeZip, Runtime: "provided.al2023", Handler: "bootstrap", MemorySize: 128,
		Timeout: 300, ZipData: archiveZip(t), State: FunctionStateActive,
	}))

	ctx, cancel := context.WithTimeout(t.Context(), 20*1e9)
	defer cancel()

	result, _, fnErr, status, err := b.InvokeFunctionWithQualifier(
		ctx, "fn", "", "", "", InvocationTypeRequestResponse, []byte(`{}`),
	)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "Unhandled", fnErr)

	var payload map[string]string
	require.NoError(t, json.Unmarshal(result, &payload, jsonx.V1()))
	assert.Equal(t, "Runtime.ExitError", payload["errorType"])
	assert.Contains(t, payload["errorMessage"], "Runtime exited with error: exit status 3")
}

func TestAwaitResult_PrefersBufferedResultOverExit(t *testing.T) {
	t.Parallel()

	const rounds = 200

	for range rounds {
		srv := newRuntimeServer(0)
		inv := &pendingInvocation{requestID: "req", result: make(chan invocationResult, 1)}
		inv.result <- invocationResult{payload: []byte(`{"ok":true}`)}
		srv.markExited(1)

		payload, isError, _, err := srv.awaitResult(t.Context(), inv, "req", time.Minute)
		require.NoError(t, err)
		require.False(t, isError)
		require.JSONEq(t, `{"ok":true}`, string(payload))
	}
}

func TestCleanupRuntime_IdentityChecked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		expectStale bool
		wantRemoved bool
	}{
		{name: "stale server keeps replacement", expectStale: true},
		{name: "current server is removed", wantRemoved: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend(
				&exitedRuntime{},
				portalloctest.New(t, 10),
				DefaultSettings(),
				"000000000000",
				"us-east-1",
			)
			t.Cleanup(func() { b.Close(context.Background()) })

			stale, current := newRuntimeServer(0), newRuntimeServer(0)
			b.runtimes["fn"] = &functionRuntime{mu: lockmetrics.New("lambda.runtime"), srv: current}

			expect := current
			if tt.expectStale {
				expect = stale
			}

			b.cleanupTimedOutRuntime("fn", expect)

			_, present := b.runtimes["fn"]
			assert.Equal(t, !tt.wantRemoved, present)
		})
	}
}

func TestInvokeSync_ExitedServerKeepsReplacement(t *testing.T) {
	t.Parallel()

	b := NewInMemoryBackend(&exitedRuntime{}, portalloctest.New(t, 10), DefaultSettings(), "000000000000", "us-east-1")
	t.Cleanup(func() { b.Close(context.Background()) })

	exited, replacement := newRuntimeServer(0), newRuntimeServer(0)
	exited.markExited(1)

	b.runtimes["fn"] = &functionRuntime{mu: lockmetrics.New("lambda.runtime"), srv: replacement}

	_, _, fnErr, _, err := b.invokeSync(
		t.Context(), &FunctionConfiguration{FunctionName: "fn"}, exited, []byte(`{}`), "", "", time.Minute,
	)
	require.NoError(t, err)
	assert.Equal(t, "Unhandled", fnErr)
	assert.Same(t, replacement, b.runtimes["fn"].srv)
}

type logExitRuntime struct {
	exitedRuntime
	logs string
}

func (r *logExitRuntime) ReadLogs(_ context.Context, _, _ string, _ bool, stdout, _ io.Writer) error {
	_, err := io.WriteString(stdout, r.logs)

	return err
}

func hostArchitecture() string {
	if runtime.GOARCH == "arm64" {
		return architectureARM
	}

	return architectureX86
}

func foreignArchitecture() string {
	if hostArchitecture() == architectureARM {
		return architectureX86
	}

	return architectureARM
}

func TestInvoke_ExecFormatExitNamesArchitecture(t *testing.T) {
	t.Parallel()

	foreign := foreignArchitecture()

	tests := []struct {
		name    string
		arch    string
		logs    string
		code    int
		wantErr bool
	}{
		{name: "foreign arch exec format", arch: foreign, logs: "exec /bootstrap: exec format error\n", code: 255, wantErr: true},
		{name: "foreign arch other failure", arch: foreign, logs: "boom\n", code: 255},
		{name: "host arch exec format", arch: hostArchitecture(), logs: "exec format error\n", code: 255},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &logExitRuntime{exitedRuntime: exitedRuntime{code: tt.code}, logs: tt.logs}
			b := NewInMemoryBackend(rt, portalloctest.New(t, 10), DefaultSettings(), "000000000000", "us-east-1")
			t.Cleanup(func() { b.Close(context.Background()) })

			require.NoError(t, b.CreateFunction(&FunctionConfiguration{
				FunctionName: "fn", FunctionArn: "arn:aws:lambda:us-east-1:000000000000:function:fn",
				PackageType: PackageTypeZip, Runtime: "provided.al2023", Handler: "bootstrap", MemorySize: 128,
				Timeout: 300, ZipData: archiveZip(t), State: FunctionStateActive, Architectures: []string{tt.arch},
			}))

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			result, _, fnErr, _, err := b.InvokeFunctionWithQualifier(
				ctx, "fn", "", "", "", InvocationTypeRequestResponse, []byte(`{}`),
			)

			if !tt.wantErr {
				require.NoError(t, err)
				assert.Equal(t, "Unhandled", fnErr)
				assert.Contains(t, string(result), fmt.Sprintf("exit status %d", tt.code))

				return
			}

			require.ErrorIs(t, err, container.ErrPlatformUnsupported)
			assert.ErrorContains(t, err, fmt.Sprintf("architecture %s", tt.arch))
		})
	}
}
