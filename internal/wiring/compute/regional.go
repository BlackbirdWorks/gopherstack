package compute

import (
	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	elbv2backend "github.com/blackbirdworks/gopherstack/services/elbv2"
)

// regionalEC2Backend maps a region to its EC2 backend, falling back to home.
func regionalEC2Backend(
	h *ec2backend.Handler, home *ec2backend.InMemoryBackend,
) func(string) *ec2backend.InMemoryBackend {
	return common.RegionalBackend[*ec2backend.InMemoryBackend](h.BackendFor, home)
}

// regionalELBv2Backend maps a region to its ELBv2 backend, falling back to home.
func regionalELBv2Backend(
	h *elbv2backend.Handler, home *elbv2backend.InMemoryBackend,
) func(string) *elbv2backend.InMemoryBackend {
	return func(region string) *elbv2backend.InMemoryBackend {
		if bk, ok := regionpeers.Backend[*elbv2backend.InMemoryBackend](h.BackendFor, region); ok {
			return bk
		}

		return home
	}
}
