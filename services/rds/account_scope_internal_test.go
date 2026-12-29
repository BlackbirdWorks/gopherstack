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

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, tt.call(b.forCaller(scopeForeign)), tt.wantErr)
		})
	}

	t.Run("foreign calls changed nothing", func(t *testing.T) {
		t.Parallel()

		_, err := b.forCaller(scopeOwner).DescribeDBInstances("scoped-inst")
		require.NoError(t, err)
		require.Empty(t, b.ListTagsForResource(b.rdsARN(arnTypeInstance, "scoped-inst")))
	})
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
