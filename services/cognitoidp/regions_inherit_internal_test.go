package cognitoidp

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errKeyDisabled = errors.New("key disabled")

type rejectingKeyState struct{}

func (rejectingKeyState) KeyUsable(context.Context, string) error { return errKeyDisabled }

func TestRegionalBackendsInheritKeyWiring(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		region string
	}{
		{name: "home region", region: "us-east-1"},
		{name: "other region", region: "eu-west-1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := NewHandler(NewInMemoryBackend("000000000000", "us-east-1", "http://localhost"), "us-east-1")
			h.Backend.SetKeyStateChecker(rejectingKeyState{})
			h.EnableRegions(t.Context())

			b := h.BackendFor(tt.region)
			require.NotNil(t, b)
			require.ErrorIs(t, b.keyState.KeyUsable(t.Context(), "arn"), errKeyDisabled)
			assert.Equal(t, h.Backend.dataKeys, b.dataKeys)
		})
	}
}
