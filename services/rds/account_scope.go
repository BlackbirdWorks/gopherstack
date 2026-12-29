package rds

import (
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
		typ, id = defaultType, ref
	}

	id = normalizeID(id)

	switch typ {
	case arnTypeInstance:
		if inst, ok := b.instances.Get(id); ok && !ownsSnapshot(caller, inst.OwnerAccountID) {
			return fmt.Errorf("%w: DBInstance %s not found", ErrInstanceNotFound, ref)
		}
	case arnTypeCluster:
		if c, ok := b.clusters.Get(id); ok && !ownsSnapshot(caller, c.OwnerAccountID) {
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

// checkResourceScope hides every instance, cluster or snapshot another account owns, whether named by
// identifier, by ARN or as the source of a copy, restore or replica.
func (h *Handler) checkResourceScope(action string, vals url.Values) error {
	caller := vals.Get(callerAccountParam)
	if caller == "" {
		return nil
	}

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

	mutating := action == actionAddTagsToResource || action == actionRemoveTagsFromResource

	return h.Backend.checkRefs(caller, refs, mutating)
}

// visibleTo reports whether an instance or cluster owner is visible to caller.
func visibleTo(caller, owner string) bool { return ownsSnapshot(caller, owner) }
