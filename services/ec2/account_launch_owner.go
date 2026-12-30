package ec2

import (
	"net/url"
	"reflect"
	"strings"
)

// launchActions start instances through a fleet, spot request or scheduled slot rather than RunInstances.
const launchActions = " RunInstances CreateFleet RequestSpotFleet RequestSpotInstances RunScheduledInstances "

func isLaunchAction(action string) bool {
	return strings.Contains(launchActions, " "+action+" ")
}

// ClaimLaunchedInstances makes caller the owner of the instances named by ids or reached through fleet, spot
// fleet and spot request ids.
func (b *InMemoryBackend) ClaimLaunchedInstances(caller string, ids []string) {
	owner := b.ownerFor(caller)
	if owner == "" || len(ids) == 0 {
		return
	}

	b.mu.Lock("ClaimLaunchedInstances")
	defer b.mu.Unlock()

	for _, id := range ids {
		for _, instID := range b.launchedInstanceIDsLocked(id) {
			if inst, ok := b.instances.Get(instID); ok && inst.OwnerID == "" {
				inst.OwnerID = owner
				b.instances.Put(inst)
			}

			b.claimInstanceENIsLocked(instID, owner)
		}
	}

	b.ownerCount.Store(int64(len(b.resourceOwners)))
}

func (b *InMemoryBackend) claimInstanceENIsLocked(instID, owner string) {
	for _, eni := range b.networkInterfaces.All() {
		if eni.InstanceID != instID {
			continue
		}

		if b.resourceOwners == nil {
			b.resourceOwners = map[string]string{}
		}

		if _, ok := b.resourceOwners[eni.ID]; !ok {
			b.resourceOwners[eni.ID] = owner
		}
	}
}

func (b *InMemoryBackend) launchedInstanceIDsLocked(id string) []string {
	switch {
	case strings.HasPrefix(id, "fleet-"):
		if f, ok := b.fleets.Get(id); ok {
			return f.InstanceIDs
		}
	case strings.HasPrefix(id, "sfr-"):
		if f, ok := b.spotFleets.Get(id); ok {
			return f.InstanceIDs
		}
	case strings.HasPrefix(id, "sir-"):
		if r, ok := b.spotRequests.Get(id); ok {
			return []string{r.InstanceID}
		}
	case strings.HasPrefix(id, "i-"):
		return []string{id}
	}

	return nil
}

// fleetOwnerLocked is the account that owns a fleet or spot fleet, for instances it launches later.
func (b *InMemoryBackend) fleetOwnerLocked(fleetID string) string { return b.resourceOwners[fleetID] }

func launchedRefs(vals url.Values, resp any) []string {
	requested := map[string]bool{}
	for _, vs := range vals {
		for _, v := range vs {
			requested[v] = true
		}
	}

	var ids []string

	walkStrings(reflect.ValueOf(resp), func(sv reflect.Value) {
		v := sv.String()
		if requested[v] {
			return
		}

		for _, p := range []string{"fleet-", "sfr-", "sir-", "i-"} {
			if strings.HasPrefix(v, p) {
				ids = append(ids, v)
			}
		}
	})

	return ids
}

const (
	assocRTB     = "rtbassoc-"
	assocEIP     = "eipassoc-"
	assocENI     = "eni-attach-"
	assocVPCCIDR = "vpc-cidr-assoc-"
)

// AssociationParent returns the resource an association or attachment id belongs to, or "".
func (b *InMemoryBackend) AssociationParent(id string) string {
	b.mu.RLock("AssociationParent")
	defer b.mu.RUnlock()

	switch {
	case strings.HasPrefix(id, assocRTB):
		return b.routeTableOfAssocLocked(id)
	case strings.HasPrefix(id, assocEIP):
		return b.addressOfAssocLocked(id)
	case strings.HasPrefix(id, assocENI):
		return b.eniIDByAttachment[id]
	case strings.HasPrefix(id, assocVPCCIDR):
		return b.vpcOfCIDRAssocLocked(id)
	}

	return b.otherAssociationParentLocked(id)
}

// otherAssociationParentLocked resolves the association kinds that name a parent in their own record.
func (b *InMemoryBackend) otherAssociationParentLocked(id string) string {
	switch {
	case strings.HasPrefix(id, "iip-assoc-"):
		if a, ok := b.iamAssociations.Get(id); ok {
			return a.InstanceID
		}
	case strings.HasPrefix(id, "subnet-cidr-assoc-"):
		return b.subnetOfCIDRAssocLocked(id)
	case strings.HasPrefix(id, "cvpn-assoc-"):
		return b.endpointOfClientVPNAssocLocked(id)
	case strings.HasPrefix(id, "secnacl-assoc-"):
		if a, ok := b.secondaryNetworkACLAssociations.Get(id); ok {
			return a.ACLID
		}
	case strings.HasPrefix(id, "vengrtbassoc-"):
		if a, ok := b.virtualEdgeRouteTableAssociations.Get(id); ok {
			return a.SecondarySubnetID
		}
	case strings.HasPrefix(id, "trunk-assoc-"):
		if a, ok := b.trunkInterfaceAssociations.Get(id); ok {
			return a.TrunkInterfaceID
		}
	case strings.HasPrefix(id, "lgw-route-table-vpc-assoc-"):
		if a, ok := b.localGatewayRouteTableVpcAssociations.Get(id); ok {
			return a.LocalGatewayRouteTableID
		}
	case strings.HasPrefix(id, "lgw-route-table-virtual-interface-group-assoc-"):
		if a, ok := b.localGatewayRouteTableVifGroupAssociations.Get(id); ok {
			return a.LocalGatewayRouteTableID
		}
	}

	return ""
}

func (b *InMemoryBackend) subnetOfCIDRAssocLocked(id string) string {
	for subnetID, assocs := range b.subnetCIDRAssociations {
		for _, a := range assocs {
			if a.AssociationID == id {
				return subnetID
			}
		}
	}

	return ""
}

func (b *InMemoryBackend) endpointOfClientVPNAssocLocked(id string) string {
	for _, ep := range b.clientVpnEndpoints.All() {
		for _, tn := range ep.TargetNetworks {
			if tn.AssociationID == id {
				return ep.ClientVpnEndpointID
			}
		}
	}

	return ""
}

func (b *InMemoryBackend) routeTableOfAssocLocked(id string) string {
	for _, rt := range b.routeTables.All() {
		for _, a := range rt.Associations {
			if a.ID == id {
				return rt.ID
			}
		}
	}

	return ""
}

func (b *InMemoryBackend) addressOfAssocLocked(id string) string {
	for _, a := range b.addresses.All() {
		if a.AssociationID == id {
			return a.AllocationID
		}
	}

	return ""
}

func (b *InMemoryBackend) vpcOfCIDRAssocLocked(id string) string {
	if vpcID := vpcOfAssocKey(b.vpcCidrAssociations, id); vpcID != "" {
		return vpcID
	}

	return vpcOfAssocKey(b.vpcIpv6CidrAssociations, id)
}

func vpcOfAssocKey[V any](m map[string]V, id string) string {
	for key := range m {
		if vpcID, assoc, ok := strings.Cut(key, ":"); ok && assoc == id {
			return vpcID
		}
	}

	return ""
}

func assocNotFoundCode(id string) string {
	if strings.HasPrefix(id, assocENI) {
		return "InvalidAttachmentID.NotFound"
	}

	return errCodeInvalidAssociationIDNotFound
}

// checkAssociationScope hides association and attachment ids whose parent resource another account owns.
func (h *Handler) checkAssociationScope(vals url.Values) error {
	caller, s := callerOf(vals), h.accountScope()
	if caller == "" || s == nil || !s.HasResourceOwners() {
		return nil
	}

	for k, vs := range vals {
		if len(vs) == 0 || (!strings.HasSuffix(k, "AssociationId") && !strings.HasSuffix(k, "AttachmentId")) {
			continue
		}

		parent := s.AssociationParent(vs[0])
		if parent != "" && len(s.ForeignResources(caller, []string{parent})) > 0 {
			return &scopedNotFoundError{code: assocNotFoundCode(vs[0]), msg: "The ID '" + vs[0] + "' does not exist"}
		}
	}

	return nil
}

// ClaimVPCResources makes caller the owner of vpcID's default route table, security group and network ACL.
func (b *InMemoryBackend) ClaimVPCResources(caller, vpcID string) {
	var ids []string

	b.mu.RLock("ClaimVPCResources")

	for _, rt := range b.routeTables.All() {
		if rt.VPCID == vpcID {
			ids = append(ids, rt.ID)
		}
	}

	for _, sg := range b.securityGroups.All() {
		if sg.VPCID == vpcID {
			ids = append(ids, sg.ID)
		}
	}

	ids = append(ids, networkACLDefaultIDPrefix+vpcID)

	for _, acl := range b.networkACLs.All() {
		if acl.VPCID == vpcID {
			ids = append(ids, acl.ID)
		}
	}

	b.mu.RUnlock()

	b.ClaimResources(caller, ids)
}
