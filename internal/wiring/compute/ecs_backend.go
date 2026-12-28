package compute

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
)

// ECSBackendOf returns the ECS in-memory backend registered in byName, or nil.
func ECSBackendOf(byName map[string]service.Registerable) *ecsbackend.InMemoryBackend {
	h, ok := byName["ECS"].(*ecsbackend.Handler)
	if !ok {
		return nil
	}

	bk, ok := h.Backend.(*ecsbackend.InMemoryBackend)
	if !ok {
		return nil
	}

	return bk
}
