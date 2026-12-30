package rds

import (
	"cmp"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/store"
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

// parameterGroupLocked resolves a DB parameter group the caller owns. Caller holds b.mu.
func (b *InMemoryBackend) parameterGroupLocked(name string) (*DBParameterGroup, bool) {
	pg, ok := b.parameterGroups.Get(name)
	if !ok || !ownsSnapshot(b.caller, pg.OwnerAccountID) {
		return nil, false
	}

	return pg, true
}

// clusterParameterGroupLocked is parameterGroupLocked for cluster parameter groups.
func (b *InMemoryBackend) clusterParameterGroupLocked(name string) (*DBParameterGroup, bool) {
	pg, ok := b.clusterParameterGroups.Get(name)
	if !ok || !ownsSnapshot(b.caller, pg.OwnerAccountID) {
		return nil, false
	}

	return pg, true
}

// subnetGroupLocked resolves a DB subnet group the caller owns. Caller holds b.mu.
func (b *InMemoryBackend) subnetGroupLocked(name string) (*DBSubnetGroup, bool) {
	sg, ok := b.subnetGroups.Get(name)
	if !ok || !ownsSnapshot(b.caller, sg.OwnerAccountID) {
		return nil, false
	}

	return sg, true
}

// optionGroupLocked resolves an option group the caller owns. Caller holds b.mu.
func (b *InMemoryBackend) optionGroupLocked(name string) (*OptionGroup, bool) {
	og, ok := b.optionGroups.Get(name)
	if !ok || !ownsSnapshot(b.caller, og.OwnerAccountID) {
		return nil, false
	}

	return og, true
}

// eventSubscriptionLocked resolves an event subscription the caller owns. Caller holds b.mu.
func (b *InMemoryBackend) eventSubscriptionLocked(name string) (*EventSubscription, bool) {
	sub, ok := b.eventSubscriptions.Get(name)
	if !ok || !ownsSnapshot(b.caller, sub.OwnerAccountID) {
		return nil, false
	}

	return sub, true
}

func (b *InMemoryBackend) subnetGroupVisibleLocked(name string) bool {
	_, ok := b.subnetGroupLocked(name)

	return ok
}

type groupLookup func(name string) (*DBParameterGroup, bool)

// describeGroupsLocked lists the caller's parameter groups from tbl, or the one named. Caller holds b.mu.
func (b *InMemoryBackend) describeGroupsLocked(
	tbl *store.Table[DBParameterGroup], lookup groupLookup, name, label string,
) ([]DBParameterGroup, error) {
	if name != "" {
		pg, exists := lookup(normalizeID(name))
		if !exists {
			return nil, fmt.Errorf("%w: %s %s not found", ErrParameterGroupNotFound, label, name)
		}

		return []DBParameterGroup{copyDBParameterGroup(pg)}, nil
	}

	result := make([]DBParameterGroup, 0, tbl.Len())

	for _, pg := range tbl.All() {
		if ownsSnapshot(b.caller, pg.OwnerAccountID) {
			result = append(result, copyDBParameterGroup(pg))
		}
	}

	slices.SortFunc(result, func(x, y DBParameterGroup) int {
		return cmp.Compare(x.DBParameterGroupName, y.DBParameterGroupName)
	})

	return result, nil
}

// copyGroupLocked clones a parameter group the caller owns into tbl under the caller's account. Caller holds b.mu.
func (b *InMemoryBackend) copyGroupLocked(
	tbl *store.Table[DBParameterGroup], lookup groupLookup, arnKind, label, source, target, description string,
) (*DBParameterGroup, error) {
	src, exists := lookup(normalizeID(source))
	if !exists {
		return nil, fmt.Errorf("%w: %s %s not found", ErrParameterGroupNotFound, label, source)
	}

	if _, alreadyExists := tbl.Get(normalizeID(target)); alreadyExists {
		return nil, fmt.Errorf("%w: %s %s already exists", ErrParameterGroupAlreadyExists, label, target)
	}

	pg := copyParameterGroupTo(src, target, description)
	pg.DBParameterGroupArn = b.rdsARN(arnKind, target)
	pg.OwnerAccountID = b.caller
	tbl.Put(pg)

	cp := copyDBParameterGroup(pg)

	return &cp, nil
}

type ownedRow[T any] interface {
	*T
	ownerAccount() string
}

// scopedView reads a resource table as one caller sees it: rows another account owns are absent.
type scopedView[T any, P ownedRow[T]] struct {
	tbl    *store.Table[T]
	caller string
}

func viewOf[T any, P ownedRow[T]](caller string, tbl *store.Table[T]) scopedView[T, P] {
	return scopedView[T, P]{tbl: tbl, caller: caller}
}

func (v scopedView[T, P]) Get(key string) (*T, bool) {
	row, ok := v.tbl.Get(key)
	if !ok || !ownsSnapshot(v.caller, P(row).ownerAccount()) {
		return nil, false
	}

	return row, true
}

func (v scopedView[T, P]) Has(key string) bool {
	_, ok := v.Get(key)

	return ok
}

func (v scopedView[T, P]) All() []*T {
	all := v.tbl.All()
	out := make([]*T, 0, len(all))

	for _, row := range all {
		if ownsSnapshot(v.caller, P(row).ownerAccount()) {
			out = append(out, row)
		}
	}

	return out
}

// describeOwnedLocked lists the caller's rows sorted by identifier, or the one row named by id.
func describeOwnedLocked[T any, P ownedRow[T]](
	v scopedView[T, P], id string, notFound error, label string, ident func(*T) string,
) ([]T, error) {
	if id != "" {
		row, ok := v.Get(id)
		if !ok {
			return nil, fmt.Errorf("%w: %s %s not found", notFound, label, id)
		}

		return []T{*row}, nil
	}

	rows := v.All()
	slices.SortFunc(rows, func(a, b *T) int { return cmp.Compare(ident(a), ident(b)) })

	out := make([]T, 0, len(rows))
	for _, r := range rows {
		out = append(out, *r)
	}

	return out, nil
}
