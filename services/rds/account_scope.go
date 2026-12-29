package rds

import (
	"cmp"
	"fmt"
	"net/url"
	"strings"
)

const (
	arnTypeInstance        = "db"
	arnTypeCluster         = "cluster"
	arnTypeSnapshot        = "snapshot"
	arnTypeClusterSnapshot = "cluster-snapshot"
)

const paramDBInstanceID = "DBInstanceIdentifier"

// rdsARNRef splits an RDS ARN into its resource type and identifier; ok is false for a bare identifier.
func rdsARNRef(ref string) (string, string, bool) {
	parts := strings.SplitN(ref, ":", 7) //nolint:mnd // arn:partition:service:region:account:type:id
	if len(parts) < 7 || parts[0] != "arn" || parts[2] != "rds" {
		return "", "", false
	}

	return parts[5], parts[6], true
}

// refInvisibleLocked returns the not-found error for a referenced instance, cluster or snapshot the caller may
// not address; unknown or unowned resources pass so the backend reports its own errors. Caller holds b.mu.
func (b *InMemoryBackend) refInvisibleLocked(caller, ref, defaultType string, mutating bool) error {
	typ, id, isARN := rdsARNRef(ref)
	if !isARN {
		typ = defaultType
	}

	if t, rest, slash := strings.Cut(typ, "/"); slash {
		typ, id = t, rest
	}

	id = normalizeID(rdsIDFromARN(cmp.Or(id, ref)))

	switch typ {
	case arnTypeInstance:
		if inst, ok := b.instanceUnscopedLocked(id); ok && !ownsSnapshot(caller, inst.OwnerAccountID) {
			return fmt.Errorf("%w: DBInstance %s not found", ErrInstanceNotFound, ref)
		}
	case arnTypeCluster:
		if c, ok := b.clusterUnscopedLocked(id); ok && !ownsSnapshot(caller, c.OwnerAccountID) {
			return fmt.Errorf("%w: DBCluster %s not found", ErrClusterNotFound, ref)
		}
	case arnTypeSnapshot:
		snap, ok := b.snapshots.Get(id)
		if ok && !b.snapshotRefVisibleLocked(
			caller, snap.OwnerAccountID, snapKindInstance, snap.DBSnapshotIdentifier, mutating,
		) {
			return fmt.Errorf("%w: DBSnapshot %s not found", ErrSnapshotNotFound, ref)
		}
	case arnTypeClusterSnapshot:
		snap, ok := b.clusterSnapshots.Get(id)
		if ok && !b.snapshotRefVisibleLocked(
			caller, snap.OwnerAccountID, snapKindCluster, snap.DBClusterSnapshotIdentifier, mutating,
		) {
			return fmt.Errorf("%w: DBClusterSnapshot %s not found", ErrClusterSnapshotNotFound, ref)
		}
	}

	return nil
}

func (b *InMemoryBackend) snapshotRefVisibleLocked(caller, owner, kind, id string, mutating bool) bool {
	if mutating {
		return ownsSnapshot(caller, owner)
	}

	return b.snapshotReachableLocked(caller, owner, kind, id, true)
}

// checkRefs reports the first referenced resource the caller may not address.
func (b *InMemoryBackend) checkRefs(caller string, refs []scopedRef, mutating bool) error {
	b.mu.RLock("checkRefs")
	defer b.mu.RUnlock()

	for _, r := range refs {
		if err := b.refInvisibleLocked(caller, r.ref, r.defaultType, mutating); err != nil {
			return err
		}
	}

	return nil
}

type scopedRef struct{ ref, defaultType string }

// scopedRefs lists every instance, cluster or snapshot a request names, whether by identifier, by ARN or as the
// source of a copy, restore or replica.
func scopedRefs(vals url.Values) []scopedRef {
	var refs []scopedRef

	collect := func(defaultType string, params ...string) {
		for _, p := range params {
			if v := vals.Get(p); v != "" {
				refs = append(refs, scopedRef{ref: v, defaultType: defaultType})
			}
		}
	}

	collect(arnTypeInstance, paramDBInstanceID, "SourceDBInstanceIdentifier", "SourceDBInstanceArn")
	collect(arnTypeCluster, "DBClusterIdentifier", "SourceDBClusterIdentifier")
	collect(arnTypeCluster, "ResourceArn", "ResourceName", "SourceArn", "ReplicationSourceIdentifier")

	return refs
}

// visibleTo reports whether an instance or cluster owner is visible to caller.
func visibleTo(caller, owner string) bool { return ownsSnapshot(caller, owner) }

// instanceUnscopedLocked reads an instance regardless of owner: for engine, reconciler and relational lookups, and
// for identifier-uniqueness checks. Caller holds b.mu.
func (b *InMemoryBackend) instanceUnscopedLocked(id string) (*DBInstance, bool) {
	return b.instances.Get(id)
}

// clusterUnscopedLocked is instanceUnscopedLocked for clusters.
func (b *InMemoryBackend) clusterUnscopedLocked(id string) (*DBCluster, bool) {
	return b.clusters.Get(id)
}

// instanceAsLocked resolves an instance another account owns as absent. Caller holds b.mu.
func (b *InMemoryBackend) instanceAsLocked(caller, id string) (*DBInstance, bool) {
	inst, ok := b.instances.Get(id)
	if !ok || !ownsSnapshot(caller, inst.OwnerAccountID) {
		return nil, false
	}

	return inst, true
}

// clusterAsLocked is instanceAsLocked for clusters.
func (b *InMemoryBackend) clusterAsLocked(caller, id string) (*DBCluster, bool) {
	c, ok := b.clusters.Get(id)
	if !ok || !ownsSnapshot(caller, c.OwnerAccountID) {
		return nil, false
	}

	return c, true
}

// instanceLocked resolves id for the request's caller; the check shares the lock the caller already holds.
func (b *InMemoryBackend) instanceLocked(id string) (*DBInstance, bool) {
	return b.instanceAsLocked(b.caller, id)
}

// clusterLocked is instanceLocked for clusters.
func (b *InMemoryBackend) clusterLocked(id string) (*DBCluster, bool) {
	return b.clusterAsLocked(b.caller, id)
}

// forCaller returns a view of b whose lookups hide other accounts' instances and clusters.
func (b *InMemoryBackend) forCaller(caller string) *InMemoryBackend {
	if caller == "" || caller == b.caller {
		return b
	}

	return &InMemoryBackend{backendCore: b.backendCore, caller: caller}
}
