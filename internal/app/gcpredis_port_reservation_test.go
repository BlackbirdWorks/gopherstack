package app

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	gcpredisbackend "github.com/blackbirdworks/gopherstack/services/gcpredis"
)

func TestReserveFixedServicePorts_GCPRedis(t *testing.T) {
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

			alloc, port := fixedPortPool(t, tt.wantTaken, gcpredisbackend.DefaultPort)

			cli := CLI{GCPRedis: gcpredisbackend.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}
