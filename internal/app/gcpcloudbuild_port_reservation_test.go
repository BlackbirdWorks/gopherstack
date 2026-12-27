package app

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	gcpcloudbuildbackend "github.com/blackbirdworks/gopherstack/services/gcpcloudbuild"
)

func TestReserveFixedServicePorts_GCPCloudBuild(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, gcpcloudbuildbackend.DefaultPort)

			cli := CLI{GCPCloudBuild: gcpcloudbuildbackend.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}
