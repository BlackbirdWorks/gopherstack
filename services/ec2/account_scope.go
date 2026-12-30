package ec2

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

const (
	paramInstanceID = "InstanceId"
	paramResourceID = "ResourceId"
)

var scopedIDParam = regexp.MustCompile(
	`^(?:[A-Za-z]+(?:\.\d+)?\.)*(InstanceId|VolumeId|SourceVolumeId|ResourceId)(\.\d+)?$`,
)

// ownerFor is the owner recorded on a new resource: empty for the backend account or an unknown caller.
func (b *InMemoryBackend) ownerFor(caller string) string {
	if caller == b.AccountID {
		return ""
	}

	return caller
}

func (b *InMemoryBackend) visibleToLocked(caller, owner string) bool {
	return caller == "" || owner == "" || owner == caller || owner == b.AccountID
}

// CheckAccountScope returns the not-found error for an instance or volume another account owns.
func (b *InMemoryBackend) CheckAccountScope(caller string, instanceIDs, volumeIDs []string) error {
	b.mu.RLock("CheckAccountScope")
	defer b.mu.RUnlock()

	for _, id := range instanceIDs {
		if inst, ok := b.instances.Get(id); ok && !b.visibleToLocked(caller, inst.OwnerID) {
			return fmt.Errorf("%w: The instance ID '%s' does not exist", ErrInstanceNotFound, id)
		}
	}

	for _, id := range volumeIDs {
		if v, ok := b.volumes.Get(id); ok && !b.visibleToLocked(caller, v.OwnerID) {
			return fmt.Errorf("%w: The volume '%s' does not exist", ErrVolumeNotFound, id)
		}
	}

	return nil
}

// VisibleInstances drops instances another account owns.
func (b *InMemoryBackend) VisibleInstances(caller string, instances []*Instance) []*Instance {
	if caller == "" {
		return instances
	}

	b.mu.RLock("VisibleInstances")
	defer b.mu.RUnlock()

	return slices.DeleteFunc(
		slices.Clone(instances),
		func(i *Instance) bool { return !b.visibleToLocked(caller, i.OwnerID) },
	)
}

// VisibleVolumes drops volumes another account owns.
func (b *InMemoryBackend) VisibleVolumes(caller string, vols []*Volume) []*Volume {
	if caller == "" {
		return vols
	}

	b.mu.RLock("VisibleVolumes")
	defer b.mu.RUnlock()

	return slices.DeleteFunc(slices.Clone(vols), func(v *Volume) bool { return !b.visibleToLocked(caller, v.OwnerID) })
}

// accountScoper is the caller-aware slice of the backend for instances and volumes.
type accountScoper interface {
	CheckAccountScope(caller string, instanceIDs, volumeIDs []string) error
	VisibleInstances(caller string, instances []*Instance) []*Instance
	VisibleVolumes(caller string, vols []*Volume) []*Volume
	HasResourceOwners() bool
	ClaimResources(caller string, ids []string)
	ReleaseResources(ids []string)
	OwnerKeysFor(ids []string) []string
	ForeignResources(caller string, candidates []string) map[string]bool
	ClaimLaunchedInstances(caller string, ids []string)
	AssociationParent(id string) string
	ClaimVPCResources(caller, vpcID string)
}

// HasResourceOwners reports whether any resource has a recorded owner account.
func (b *InMemoryBackend) HasResourceOwners() bool { return b.hasOwners() }

func (h *Handler) accountScope() accountScoper {
	s, _ := h.Backend.(accountScoper)

	return s
}

// checkAccountScope hides the instances and volumes another account owns from by-ID requests.
func (h *Handler) checkAccountScope(vals url.Values) error {
	caller, s := callerOf(vals), h.accountScope()
	if caller == "" || s == nil {
		return nil
	}

	var instanceIDs, volumeIDs []string

	for k, v := range vals {
		m := scopedIDParam.FindStringSubmatch(k)
		if m == nil || len(v) == 0 || isPayloadKey(k) {
			continue
		}

		switch {
		case m[1] == paramInstanceID, m[1] == paramResourceID && strings.HasPrefix(v[0], "i-"):
			instanceIDs = append(instanceIDs, v[0])
		case m[1] == "VolumeId", m[1] == "SourceVolumeId", m[1] == paramResourceID && strings.HasPrefix(v[0], "vol-"):
			volumeIDs = append(volumeIDs, v[0])
		}
	}

	return s.CheckAccountScope(caller, instanceIDs, volumeIDs)
}
