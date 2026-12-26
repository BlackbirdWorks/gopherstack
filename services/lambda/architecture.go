package lambda

import (
	"errors"
	"fmt"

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
