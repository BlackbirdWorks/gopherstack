package container_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

var errExecBroken = errors.New("exec broken")

type scriptedExecutor struct {
	err    error
	ctx    context.Context //nolint:containedctx // records the call's context to check it ends with the call
	output string
	stderr string
	got    container.ExecRequest
}

func (s *scriptedExecutor) StreamExec(ctx context.Context, req container.ExecRequest) error {
	s.ctx = ctx
	s.got = req
	_, _ = req.Stdout.Write([]byte(s.output))

	if req.Stderr != nil {
		_, _ = req.Stderr.Write([]byte(s.stderr))
	}

	return s.err
}

func TestKubernetesRuntime_ExecRunsInFunctionContainer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err      error
		wantErr  error
		name     string
		output   string
		stderr   string
		wantCode int
	}{
		{name: "success", output: "out", stderr: "diag"},
		{name: "exit status", output: "x", err: utilexec.CodeExitError{Err: errExecBroken, Code: 3}, wantCode: 3},
		{name: "transport error", err: errExecBroken, wantErr: errExecBroken},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ex := &scriptedExecutor{output: tc.output, stderr: tc.stderr, err: tc.err}
			rt, _ := newK8s(t, nil, container.KubernetesConfig{Executor: ex})

			res, err := rt.Exec(t.Context(), "pod-1", []string{"ls"})
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.output, res.Stdout)
			assert.Equal(t, tc.stderr, res.Stderr, "stderr is kept apart from stdout")
			require.Error(t, ex.ctx.Err(), "the exec context ends with the call so no resize worker lingers")
			assert.Equal(t, tc.wantCode, res.ExitCode)
			assert.Equal(t, "pod-1", ex.got.Pod)
			assert.Equal(t, []string{"ls"}, ex.got.Command)
			assert.NotEmpty(t, ex.got.Container)

			var buf bytes.Buffer

			code, err := rt.ExecStream(t.Context(), "pod-1", []string{"ls"}, &buf)
			require.NoError(t, err)
			assert.Equal(t, tc.wantCode, code)
			assert.Equal(t, tc.output, buf.String())
		})
	}
}

func TestKubernetesRuntime_ExecWithoutClusterConnection(t *testing.T) {
	t.Parallel()

	rt, _ := newK8s(t, nil, container.KubernetesConfig{})

	_, err := rt.Exec(t.Context(), "pod-1", []string{"ls"})
	require.ErrorIs(t, err, container.ErrExecNoConfig)
}
