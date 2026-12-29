package lambda

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

type execRuntime struct {
	container.Runtime
	listErr  error
	listOut  string
	cmds     []string
	listExit int
	mu       sync.Mutex
}

func (e *execRuntime) Exec(_ context.Context, _ string, cmd []string) (container.ExecResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	script := cmd[len(cmd)-1]
	e.cmds = append(e.cmds, script)

	if script == imageExtensionListScript {
		return container.ExecResult{Stdout: e.listOut, ExitCode: e.listExit}, e.listErr
	}

	return container.ExecResult{}, nil
}

func TestStartImageExtensions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		listErr     error
		name        string
		listOut     string
		wantStarted bool
		wantKnown   bool
		listExit    int
	}{
		{name: "two extensions", listOut: "alpha\nbeta\n", wantStarted: true, wantKnown: true},
		{name: "no extensions", listOut: "", wantKnown: true},
		{name: "no shell", listExit: 127},
		{name: "exec unsupported", listErr: container.ErrExecUnsupported},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &execRuntime{listOut: tt.listOut, listExit: tt.listExit, listErr: tt.listErr}
			b := &InMemoryBackend{docker: rt}
			srv := newRuntimeServer(0)

			t.Cleanup(func() { srv.stop(context.Background()) })
			srv.exts.holdInit()
			b.startImageExtensions(t.Context(), srv, "cid")

			rt.mu.Lock()
			started := len(rt.cmds) == 2 && rt.cmds[1] == imageExtensionStartScript
			rt.mu.Unlock()

			assert.Equal(t, tt.wantStarted, started)

			srv.exts.mu.RLock("test")
			known, holding := srv.exts.externalKnown, srv.exts.holding
			srv.exts.mu.RUnlock()

			assert.Equal(t, tt.wantKnown, known)
			assert.False(t, holding, "the init hold is always released")

			if tt.wantStarted {
				_, hasAlpha := srv.exts.externalNames["alpha"]
				assert.True(t, hasAlpha)
			}
		})
	}
}

func TestImageInitHoldBlocksRegistrationUntilDiscovery(t *testing.T) {
	t.Parallel()

	h := newExtHarness(t)
	h.srv.exts.holdInit()

	done := make(chan int, 1)

	go func() {
		status, _, _, _ := h.doRaw(t.Context(), http.MethodPost, "/2020-01-01/extension/register",
			map[string]string{headerExtensionName: "internal"}, `{"events":["SHUTDOWN"]}`)
		done <- status
	}()

	select {
	case <-done:
		t.Fatal("registration must wait for extension discovery")
	default:
	}

	h.srv.exts.setExternal([]string{"ext"})
	assert.Equal(t, http.StatusBadRequest, <-done)
}

func TestExtensionStartLoopTagsExtensionOutput(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ext := filepath.Join(dir, "ext")
	require.NoError(
		t,
		os.WriteFile(ext, []byte("#!/bin/sh\necho out-line\necho err-line >&2\nprintf partial\n"), 0o600),
	)
	require.NoError(t, os.Chmod(ext, 0o755)) // #nosec G302

	script := strings.ReplaceAll(extensionStartLoop, "/opt/extensions", dir) + "wait\n"
	out, err := exec.CommandContext(t.Context(), "/bin/sh", "-c", script).CombinedOutput()

	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		t.Skipf("no /bin/sh: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	want := []string{
		extensionLogMarker + "err-line", extensionLogMarker + "out-line", extensionLogMarker + "partial",
	}

	assert.ElementsMatch(t, want, lines)
}

type shelllessRuntime struct {
	container.Runtime

	listErr error
	started chan string
	out     map[string]string
	files   []container.FileEntry
}

func (s *shelllessRuntime) Exec(context.Context, string, []string) (container.ExecResult, error) {
	return container.ExecResult{ExitCode: 127}, nil
}

func (s *shelllessRuntime) ListDir(context.Context, string, string) ([]container.FileEntry, error) {
	return s.files, s.listErr
}

func (s *shelllessRuntime) ExecStream(_ context.Context, _ string, cmd []string, out io.Writer) (int, error) {
	_, _ = io.WriteString(out, s.out[cmd[0]])
	s.started <- cmd[0]

	return 0, nil
}

func TestStartImageExtensionsWithoutShell(t *testing.T) {
	t.Parallel()

	exe := func(name string) container.FileEntry { return container.FileEntry{Name: name, Mode: 0o755} }

	tests := []struct {
		listErr   error
		name      string
		files     []container.FileEntry
		wantRun   []string
		wantLines []string
		wantKnown bool
	}{
		{
			name:      "executables only",
			files:     []container.FileEntry{exe("alpha"), {Name: "readme", Mode: 0o644}},
			wantRun:   []string{"/opt/extensions/alpha"},
			wantLines: []string{"hello", "partial"},
			wantKnown: true,
		},
		{name: "no extensions dir", listErr: container.ErrPathNotFound, wantKnown: true},
		{name: "listing unsupported", listErr: container.ErrDirListUnsupported},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rt := &shelllessRuntime{
				listErr: tt.listErr, files: tt.files, started: make(chan string, 4),
				out: map[string]string{"/opt/extensions/alpha": "hello\npartial"},
			}
			b := &InMemoryBackend{docker: rt}
			srv := newRuntimeServer(0)

			t.Cleanup(func() { srv.stop(context.Background()) })

			lines := make(chan []byte, 8)
			srv.tel.mu.Lock("test")
			srv.tel.subs = map[string]*subscriber{"x": {
				in: lines, sub: subscription{api: apiTelemetry, types: map[string]bool{typeExtension: true}},
			}}
			srv.tel.mu.Unlock()

			t.Cleanup(func() {
				srv.tel.mu.Lock("test")
				srv.tel.subs = nil
				srv.tel.mu.Unlock()
			})

			srv.exts.holdInit()
			b.startImageExtensions(t.Context(), srv, "cid")

			var ran []string
			for range tt.wantRun {
				ran = append(ran, <-rt.started)
			}

			assert.Equal(t, tt.wantRun, ran)

			srv.exts.mu.RLock("test")
			known, holding := srv.exts.externalKnown, srv.exts.holding
			srv.exts.mu.RUnlock()

			assert.Equal(t, tt.wantKnown, known)
			assert.False(t, holding)

			for _, want := range tt.wantLines {
				assert.Contains(t, string(<-lines), want)
			}
		})
	}
}

type blockingRuntime struct {
	container.Runtime

	started chan struct{}
	ended   chan error
	files   []container.FileEntry
}

func (s *blockingRuntime) Exec(context.Context, string, []string) (container.ExecResult, error) {
	return container.ExecResult{ExitCode: 127}, nil
}

func (s *blockingRuntime) ListDir(context.Context, string, string) ([]container.FileEntry, error) {
	return s.files, nil
}

func (s *blockingRuntime) ExecStream(ctx context.Context, _ string, _ []string, _ io.Writer) (int, error) {
	s.started <- struct{}{}
	<-ctx.Done()
	s.ended <- ctx.Err()

	return 0, ctx.Err()
}

func TestDirectExtensionsEndWithTheRuntime(t *testing.T) {
	t.Parallel()

	rt := &blockingRuntime{
		files:   []container.FileEntry{{Name: "alpha", Mode: 0o755}},
		started: make(chan struct{}, 1), ended: make(chan error, 1),
	}
	b := &InMemoryBackend{docker: rt}
	srv := newRuntimeServer(0)

	srv.exts.holdInit()
	b.startImageExtensions(t.Context(), srv, "cid")
	<-rt.started

	select {
	case <-rt.ended:
		t.Fatal("extension stream ended before the runtime stopped")
	default:
	}

	srv.stop(context.Background())

	require.ErrorIs(t, <-rt.ended, context.Canceled)
}
