package lambda

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

// Supported values of Settings.Isolation.
const (
	IsolationContainer   = "container"
	IsolationGVisor      = "gvisor"
	IsolationKata        = "kata"
	IsolationFirecracker = "firecracker"
)

// ErrInvalidIsolation is returned for an unknown --lambda-isolation value.
var ErrInvalidIsolation = errors.New("invalid lambda isolation")

// ErrIsolationNeedsRuntime is returned when an isolated mode is requested but no container runtime is available.
var ErrIsolationNeedsRuntime = errors.New("lambda isolation requires a reachable container runtime")

func isolationFromEnv() string {
	if v := os.Getenv("LAMBDA_ISOLATION"); v != "" {
		return v
	}

	return IsolationContainer
}

// isolationCandidates returns the daemon runtime names acceptable for an isolation mode.
func isolationCandidates(mode string) ([]string, error) {
	switch mode {
	case "", IsolationContainer:
		return nil, nil
	case IsolationGVisor:
		return []string{"runsc"}, nil
	case IsolationKata:
		return []string{"kata", "kata-runtime"}, nil
	case IsolationFirecracker:
		return nil, nil
	default:
		return nil, fmt.Errorf("%w %q: want container, gvisor, kata or firecracker", ErrInvalidIsolation, mode)
	}
}

// resolveIsolation validates mode against the daemon and returns the OCI runtime name ("" for the default).
func resolveIsolation(ctx context.Context, mode string, rt container.Runtime) (string, error) {
	candidates, err := isolationCandidates(mode)
	if err != nil || len(candidates) == 0 {
		return "", err
	}

	if rt == nil {
		return "", fmt.Errorf("%w (--lambda-isolation=%s)", ErrIsolationNeedsRuntime, mode)
	}

	name, err := container.ResolveOCIRuntime(ctx, rt, candidates...)
	if err != nil {
		return "", fmt.Errorf("--lambda-isolation=%s: %w", mode, err)
	}

	return name, nil
}

// noteMicroVM logs once per function that firecracker isolation is mocked: the container executor runs it.
func (b *InMemoryBackend) noteMicroVM(ctx context.Context, fn *FunctionConfiguration) {
	if !b.microVMMock {
		return
	}

	if _, seen := b.microVMLogged.LoadOrStore(fn.FunctionName, struct{}{}); seen {
		return
	}

	logger.Load(ctx).InfoContext(ctx, "would run in a Firecracker micro-VM", "function", fn.FunctionName)
}
