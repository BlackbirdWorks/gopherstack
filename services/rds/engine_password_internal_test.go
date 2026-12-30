package rds

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type noRuntime struct{ EngineRuntime }

func TestApplyMasterPasswordTargetsOnlyTheValidatedUnit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		replaced  bool
		wantCalls int32
	}{
		{name: "validated unit still attached", wantCalls: 1},
		{name: "replaced by another unit", replaced: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32

			b := NewInMemoryBackend("000000000000", "us-east-1")
			t.Cleanup(b.Close)
			b.EnableEngine(EngineConfig{
				Runtime: noRuntime{},
				SetPassword: func(context.Context, EngineLogin, string) error {
					calls.Add(1)

					return nil
				},
			})

			validated := &liveDB{key: "unit", ready: true, gone: make(chan struct{})}
			attached := validated

			if tt.replaced {
				attached = &liveDB{key: "unit", ready: true, gone: make(chan struct{})}
			}

			b.mu.Lock("test")
			b.engine.units["unit"] = attached
			b.mu.Unlock()

			require.NoError(t, b.applyMasterPassword(validated, "new-password", ErrInvalidDBInstanceState))
			assert.Equal(t, tt.wantCalls, calls.Load())
		})
	}
}

func TestIAMTargetUsesResourceOwnerAccount(t *testing.T) {
	t.Parallel()

	b := newScopedBackend(t)

	tests := []struct {
		name string
		key  string
		id   string
	}{
		{name: "instance", key: unitKeyForInstance("scoped-inst"), id: "scoped-inst"},
		{name: "cluster", key: unitKeyForCluster("scoped-cluster"), id: "scoped-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			target := iamAuthTarget{account: "000000000000"}

			b.mu.RLock("test")
			defer b.mu.RUnlock()

			b.fillIAMTarget(&liveDB{key: tt.key, resourceID: tt.id}, &target)

			assert.Equal(t, scopeOwner, target.account)
		})
	}

	t.Run("legacy record without owner keeps the backend account", func(t *testing.T) {
		t.Parallel()

		legacy := NewInMemoryBackend("000000000000", "us-east-1")
		t.Cleanup(legacy.Close)

		_, err := legacy.CreateDBInstance("old", "postgres", "db.t3.micro", "", "admin", "", 20,
			DBInstanceOptions{MasterUserPassword: "Passw0rd!x"})
		require.NoError(t, err)

		target := iamAuthTarget{account: "000000000000"}

		legacy.mu.RLock("test")
		defer legacy.mu.RUnlock()

		legacy.fillIAMTarget(&liveDB{key: unitKeyForInstance("old"), resourceID: "old"}, &target)

		assert.Equal(t, "000000000000", target.account)
	})
}
