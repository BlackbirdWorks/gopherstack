package rds

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	scopeOwner   = "111111111111"
	scopeForeign = "222222222222"
)

func discard[T any](_ T, err error) error { return err }

func newScopedBackend(t *testing.T) *InMemoryBackend {
	t.Helper()

	b := NewInMemoryBackend("000000000000", "us-east-1")
	t.Cleanup(b.Close)

	owner := b.forCaller(scopeOwner)

	_, err := owner.CreateDBInstance("scoped-inst", "postgres", "db.t3.micro", "", "admin", "", 20,
		DBInstanceOptions{CallerAccount: scopeOwner, MasterUserPassword: "Passw0rd!x"})
	require.NoError(t, err)

	_, err = owner.CreateDBCluster("scoped-cluster", "aurora-postgresql", "admin", "", "", 0, nil,
		DBClusterOptions{CallerAccount: scopeOwner, MasterUserPassword: "Passw0rd!x"})
	require.NoError(t, err)

	return b
}

func TestScopedLookups(t *testing.T) {
	t.Parallel()

	b := newScopedBackend(t)

	tests := []struct {
		name   string
		caller string
		want   bool
	}{
		{name: "owner", caller: scopeOwner, want: true},
		{name: "foreign", caller: scopeForeign, want: false},
		{name: "no identity", caller: "", want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			v := b.forCaller(tt.caller)

			b.mu.RLock("test")
			defer b.mu.RUnlock()

			_, gotInst := v.instanceLocked("scoped-inst")
			_, gotCluster := v.clusterLocked("scoped-cluster")
			_, rawInst := v.instanceUnscopedLocked("scoped-inst")

			assert.Equal(t, tt.want, gotInst)
			assert.Equal(t, tt.want, gotCluster)
			assert.True(t, rawInst, "unscoped lookups ignore the caller")
		})
	}
}

func TestForeignCallerBackendOpsReportNotFound(t *testing.T) {
	t.Parallel()

	b := newScopedBackend(t)

	tests := []struct {
		call    func(v *InMemoryBackend) error
		wantErr error
		name    string
	}{
		{name: "delete instance", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.DeleteDBInstance("scoped-inst")) }},
		{name: "modify instance", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error {
				return discard(v.ModifyDBInstance("scoped-inst", "db.t3.small", 0, DBInstanceOptions{}))
			}},
		{name: "reboot instance", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.RebootDBInstance("scoped-inst")) }},
		{name: "stop instance", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.StopDBInstance("scoped-inst")) }},
		{name: "start instance", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.StartDBInstance("scoped-inst")) }},
		{name: "promote replica", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.PromoteReadReplica("scoped-inst")) }},
		{name: "describe instance", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.DescribeDBInstances("scoped-inst")) }},
		{name: "delete cluster", wantErr: ErrClusterNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.DeleteDBCluster("scoped-cluster")) }},
		{name: "stop cluster", wantErr: ErrClusterNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.StopDBCluster("scoped-cluster")) }},
		{name: "start cluster", wantErr: ErrClusterNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.StartDBCluster("scoped-cluster")) }},
		{name: "reboot cluster", wantErr: ErrClusterNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.RebootDBCluster("scoped-cluster")) }},
		{name: "failover cluster", wantErr: ErrClusterNotFound,
			call: func(v *InMemoryBackend) error { return discard(v.FailoverDBCluster("scoped-cluster", "")) }},
		{name: "modify cluster", wantErr: ErrClusterNotFound,
			call: func(v *InMemoryBackend) error {
				return discard(v.ModifyDBCluster("scoped-cluster", "", DBClusterOptions{}))
			}},
		{name: "tag instance", wantErr: ErrInstanceNotFound,
			call: func(v *InMemoryBackend) error {
				return v.TagResourceChecked(v.rdsARN(arnTypeInstance, "scoped-inst"), []Tag{{Key: "k", Value: "v"}})
			}},
		{name: "untag cluster", wantErr: ErrClusterNotFound,
			call: func(v *InMemoryBackend) error {
				return v.UntagResourceChecked(v.rdsARN(arnTypeCluster, "scoped-cluster"), []string{"k"})
			}},
	}

	t.Cleanup(func() {
		_, err := b.forCaller(scopeOwner).DescribeDBInstances("scoped-inst")
		assert.NoError(t, err)
		assert.Empty(t, b.ListTagsForResource(b.rdsARN(arnTypeInstance, "scoped-inst")),
			"foreign calls changed nothing")
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, tt.call(b.forCaller(scopeForeign)), tt.wantErr)
		})
	}
}

func TestOwnerBackendOpsStillWork(t *testing.T) {
	t.Parallel()

	b := newScopedBackend(t)
	owner := b.forCaller(scopeOwner)

	require.NoError(
		t,
		owner.TagResourceChecked(b.rdsARN(arnTypeInstance, "scoped-inst"), []Tag{{Key: "k", Value: "v"}}),
	)

	_, err := owner.RebootDBInstance("scoped-inst")
	require.NoError(t, err)

	_, err = owner.DeleteDBInstance("scoped-inst")
	require.NoError(t, err)
}

func TestSnapshotReferenceVisibility(t *testing.T) {
	t.Parallel()

	b := NewInMemoryBackend("000000000000", "us-east-1")
	t.Cleanup(b.Close)

	_, err := b.forCaller(scopeOwner).CreateDBInstance("snap-src", "postgres", "db.t3.micro", "", "admin", "", 20,
		DBInstanceOptions{CallerAccount: scopeOwner, MasterUserPassword: "Passw0rd!x"})
	require.NoError(t, err)

	_, err = b.CreateDBSnapshotAs(scopeOwner, "shared-snap", "snap-src")
	require.NoError(t, err)

	_, err = b.ModifyDBSnapshotAttributeAs(scopeOwner, "shared-snap", "restore", []string{scopeForeign}, nil)
	require.NoError(t, err)

	_, err = b.CreateDBSnapshotAs(scopeOwner, "private-snap", "snap-src")
	require.NoError(t, err)

	tests := []struct {
		name     string
		ref      string
		caller   string
		mutating bool
		hidden   bool
	}{
		{name: "owner mutates", ref: "shared-snap", caller: scopeOwner, mutating: true},
		{name: "shared reader restores", ref: "shared-snap", caller: scopeForeign},
		{
			name:     "shared reader cannot delete or modify",
			ref:      "shared-snap",
			caller:   scopeForeign,
			mutating: true,
			hidden:   true,
		},
		{name: "unshared reader hidden", ref: "private-snap", caller: scopeForeign, hidden: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rerr := b.checkRefs(tt.caller, []scopedRef{{ref: tt.ref, defaultType: arnTypeSnapshot}}, tt.mutating)
			if tt.hidden {
				require.ErrorIs(t, rerr, ErrSnapshotNotFound)

				return
			}

			require.NoError(t, rerr)
		})
	}
}

func TestCreateInstanceNeedsVisibleCluster(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		caller  string
		cluster string
	}{
		{name: "absent cluster", caller: scopeOwner, cluster: "no-such-cluster", wantErr: ErrClusterNotFound},
		{name: "foreign cluster", caller: scopeForeign, cluster: "scoped-cluster", wantErr: ErrClusterNotFound},
		{name: "own cluster", caller: scopeOwner, cluster: "scoped-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newScopedBackend(t)

			_, err := b.forCaller(tt.caller).CreateDBInstance(
				"member", "aurora-postgresql", "db.r5.large", "", "admin", "", 1,
				DBInstanceOptions{
					CallerAccount: tt.caller, DBClusterIdentifier: tt.cluster, MasterUserPassword: "Passw0rd!x",
				},
			)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				_, descErr := b.DescribeDBInstances("member")
				require.ErrorIs(t, descErr, ErrInstanceNotFound, "a rejected create must store nothing")

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestCapturedDataIsBoundToItsSource(t *testing.T) {
	t.Parallel()

	b := newScopedBackend(t)
	owner := b.forCaller(scopeOwner)

	instData, err := owner.captureInstanceData("scoped-inst")
	require.NoError(t, err)
	require.False(t, instData.source.IsZero())

	clusterData, err := owner.captureClusterData("scoped-cluster")
	require.NoError(t, err)
	require.False(t, clusterData.source.IsZero())

	foreign, err := b.forCaller(scopeForeign).captureInstanceData("scoped-inst")
	require.NoError(t, err)
	assert.True(t, foreign.source.IsZero(), "another account's instance is not captured")

	_, err = owner.DeleteDBInstance("scoped-inst")
	require.NoError(t, err)

	_, err = b.forCaller(scopeForeign).CreateDBInstance("scoped-inst", "postgres", "db.t3.micro", "", "admin", "", 20,
		DBInstanceOptions{CallerAccount: scopeForeign, MasterUserPassword: "Passw0rd!x"})
	require.NoError(t, err)

	_, err = b.forCaller(scopeForeign).deleteDBInstanceLocked("scoped-inst", false, "stale-final", false, instData)
	require.ErrorIs(t, err, ErrInstanceNotFound, "data captured from the earlier instance must not reach the new one")

	_, err = b.DescribeDBInstances("scoped-inst")
	require.NoError(t, err, "the replacement instance survives the rejected delete")
}

func TestApplyMaintenanceActionOnlyConsumesTheNamedResourcesAction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ref     func(b *InMemoryBackend) string
		wantErr error
		name    string
	}{
		{name: "instance arn of another account", wantErr: ErrResourceNotFound,
			ref: func(b *InMemoryBackend) string { return b.rdsARN(arnTypeInstance, "shared") }},
		{name: "own cluster arn leaves the instance action",
			ref: func(b *InMemoryBackend) string { return b.rdsARN(arnTypeCluster, "shared") }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend("000000000000", "us-east-1")
			t.Cleanup(b.Close)

			inst, err := b.forCaller(scopeOwner).CreateDBInstance(
				"shared", "postgres", "db.t3.micro", "", "admin", "", 20,
				DBInstanceOptions{CallerAccount: scopeOwner, MasterUserPassword: "Passw0rd!x"},
			)
			require.NoError(t, err)

			_, err = b.forCaller(scopeForeign).CreateDBCluster("shared", "aurora-postgresql", "admin", "", "", 0, nil,
				DBClusterOptions{CallerAccount: scopeForeign, MasterUserPassword: "Passw0rd!x"})
			require.NoError(t, err)

			b.mu.Lock("test")
			stored, _ := b.instanceUnscopedLocked(inst.DBInstanceIdentifier)
			b.registerDBUpgradeActionLocked(stored)
			b.mu.Unlock()

			foreign := b.forCaller(scopeForeign)
			_, err = foreign.ApplyPendingMaintenanceAction(tt.ref(b), pendingActionDBUpgrade, "immediate")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Len(t, b.DescribePendingMaintenanceActions(b.rdsARN(arnTypeInstance, "shared")), 1,
				"the other account's instance action is still pending")
		})
	}
}
