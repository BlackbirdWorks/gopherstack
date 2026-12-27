package lambda

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

const architectureARM = "arm64"

// platformForArchitectures maps the function's Architectures to a container platform; "" when unknown.
func platformForArchitectures(archs []string) string {
	arch := architectureX86
	if len(archs) > 0 {
		arch = archs[0]
	}

	switch arch {
	case architectureARM:
		return "linux/arm64"
	case architectureX86:
		return "linux/amd64"
	default:
		return ""
	}
}

// architectureStartError names the architecture when the runtime rejected the function's platform.
func architectureStartError(fn *FunctionConfiguration, err error) error {
	if !errors.Is(err, container.ErrPlatformUnsupported) {
		return err
	}

	arch := architectureX86
	if len(fn.Architectures) > 0 {
		arch = fn.Architectures[0]
	}

	return fmt.Errorf(
		"architecture %s (%s) cannot run on this host; install qemu/binfmt emulation or use a native one: %w",
		arch, platformForArchitectures(fn.Architectures), err,
	)
}

// exitLogTail is how many trailing log lines are inspected when a container exits.
const exitLogTail = "20"

// exitLogReadTimeout bounds the best-effort log read so a stalled log endpoint cannot delay exit reporting.
const exitLogReadTimeout = 5 * time.Second

// exitArchitectureError names the architecture when a failed container's output shows its binary cannot exec here.
func (b *InMemoryBackend) exitArchitectureError(
	ctx context.Context,
	fn *FunctionConfiguration,
	containerID string,
) error {
	lr, ok := b.docker.(container.LogReader)
	platform := platformForArchitectures(fn.Architectures)

	if !ok || platform == "" || platform == "linux/"+runtime.GOARCH {
		return nil
	}

	var out bytes.Buffer

	readCtx, cancel := context.WithTimeout(ctx, exitLogReadTimeout)
	defer cancel()

	_ = lr.ReadLogs(readCtx, containerID, exitLogTail, false, &out, &out)

	perr := container.PlatformExitError(platform, out.String())
	if perr == nil {
		return nil
	}

	return architectureStartError(fn, perr)
}
