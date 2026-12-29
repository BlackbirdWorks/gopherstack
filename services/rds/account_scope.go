package rds

import (
	"fmt"
	"net/url"
)

// InstanceOwner returns the owning account of an instance, "" when unrecorded or unknown.
func (b *InMemoryBackend) InstanceOwner(id string) string {
	b.mu.RLock("InstanceOwner")
	defer b.mu.RUnlock()

	if inst, ok := b.instances.Get(normalizeID(rdsIDFromARN(id))); ok {
		return inst.OwnerAccountID
	}

	return ""
}

// ClusterOwner returns the owning account of a cluster, "" when unrecorded or unknown.
func (b *InMemoryBackend) ClusterOwner(id string) string {
	b.mu.RLock("ClusterOwner")
	defer b.mu.RUnlock()

	if c, ok := b.clusters.Get(normalizeID(rdsIDFromARN(id))); ok {
		return c.OwnerAccountID
	}

	return ""
}

// SetInstanceOwner records the account that owns an existing instance.
func (b *InMemoryBackend) SetInstanceOwner(id, account string) {
	b.mu.Lock("SetInstanceOwner")
	defer b.mu.Unlock()

	if inst, ok := b.instances.Get(normalizeID(id)); ok {
		inst.OwnerAccountID = account
	}
}

// SetClusterOwner records the account that owns an existing cluster.
func (b *InMemoryBackend) SetClusterOwner(id, account string) {
	b.mu.Lock("SetClusterOwner")
	defer b.mu.Unlock()

	if c, ok := b.clusters.Get(normalizeID(id)); ok {
		c.OwnerAccountID = account
	}
}

// checkResourceScope hides an instance or cluster owned by another account behind its not-found error.
func (h *Handler) checkResourceScope(vals url.Values) error {
	caller := vals.Get(callerAccountParam)
	sc := h.Backend

	if caller == "" {
		return nil
	}

	if id := vals.Get("DBInstanceIdentifier"); id != "" && !ownsSnapshot(caller, sc.InstanceOwner(id)) {
		return fmt.Errorf("%w: DBInstance %s not found", ErrInstanceNotFound, id)
	}

	if id := vals.Get("DBClusterIdentifier"); id != "" && !ownsSnapshot(caller, sc.ClusterOwner(id)) {
		return fmt.Errorf("%w: DBCluster %s not found", ErrClusterNotFound, id)
	}

	return nil
}

// claimInstance makes the caller the owner of the instance a create or restore action made.
func (h *Handler) claimInstance(vals url.Values) func(any, error) (any, error) {
	return func(resp any, err error) (any, error) {
		if caller := vals.Get(callerAccountParam); err == nil && caller != "" {
			h.Backend.SetInstanceOwner(vals.Get("DBInstanceIdentifier"), caller)
		}

		return resp, err
	}
}

// claimInstancePITR is claimInstance for point-in-time restore, which names the new instance as its target.
func (h *Handler) claimInstancePITR(vals url.Values) func(any, error) (any, error) {
	return func(resp any, err error) (any, error) {
		if caller := vals.Get(callerAccountParam); err == nil && caller != "" {
			h.Backend.SetInstanceOwner(vals.Get("TargetDBInstanceIdentifier"), caller)
		}

		return resp, err
	}
}

// claimCluster makes the caller the owner of the cluster a create or restore action made.
func (h *Handler) claimCluster(vals url.Values) func(any, error) (any, error) {
	return func(resp any, err error) (any, error) {
		if caller := vals.Get(callerAccountParam); err == nil && caller != "" {
			h.Backend.SetClusterOwner(vals.Get("DBClusterIdentifier"), caller)
		}

		return resp, err
	}
}

// visibleTo reports whether an instance or cluster owner is visible to caller.
func visibleTo(caller, owner string) bool { return ownsSnapshot(caller, owner) }
