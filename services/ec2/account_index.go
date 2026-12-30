package ec2

import (
	"maps"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
)

const (
	paramKeyName = "KeyName"
	paramLTName  = "LaunchTemplateName"
	paramGroup   = "GroupName"
)

// scopedNotFoundError is the not-found error another account sees for a resource it does not own.
type scopedNotFoundError struct {
	code string
	msg  string
}

func (e *scopedNotFoundError) Error() string { return e.code + ": " + e.msg }

func (b *InMemoryBackend) hasOwners() bool { return b.ownerCount.Load() > 0 }

// ClaimResources records caller as the owner of ids, keeping an existing owner.
func (b *InMemoryBackend) ClaimResources(caller string, ids []string) {
	if caller == "" || caller == b.AccountID || len(ids) == 0 {
		return
	}

	b.mu.Lock("ClaimResources")
	defer b.mu.Unlock()

	if b.resourceOwners == nil {
		b.resourceOwners = make(map[string]string, len(ids))
	}

	for _, id := range ids {
		if b.claimOwnerFieldLocked(id, caller) {
			continue
		}

		if _, ok := b.resourceOwners[id]; !ok {
			b.resourceOwners[id] = caller
		}

		if name, isKey := strings.CutPrefix(id, keyNamePrefix); isKey {
			b.claimKeyPairIDLocked(name, caller)
		}

		if lt, isLT := b.launchTemplates.Get(id); isLT && strings.HasPrefix(id, prefixLT) {
			if _, ok := b.resourceOwners[ltNamePrefix+lt.Name]; !ok {
				b.resourceOwners[ltNamePrefix+lt.Name] = caller
			}
		}
	}

	b.ownerCount.Store(int64(len(b.resourceOwners)))
}

func (b *InMemoryBackend) claimKeyPairIDLocked(name, caller string) {
	for _, kp := range b.keyPairs.All() {
		if kp.Name == name {
			if _, ok := b.resourceOwners[kp.KeyPairID]; !ok {
				b.resourceOwners[kp.KeyPairID] = caller
			}
		}
	}
}

// claimOwnerFieldLocked records caller on an instance or volume, which keep their owner in OwnerID.
func (b *InMemoryBackend) claimOwnerFieldLocked(id, caller string) bool {
	switch {
	case strings.HasPrefix(id, "i-"):
		if inst, ok := b.instances.Get(id); ok && inst.OwnerID == "" {
			inst.OwnerID = caller
			b.instances.Put(inst)
		}
	case strings.HasPrefix(id, "vol-"):
		if v, ok := b.volumes.Get(id); ok && v.OwnerID == "" {
			v.OwnerID = caller
			b.volumes.Put(v)
		}
	default:
		return false
	}

	return true
}

// OwnerKeysFor expands ids to every owner-index key they hold: a launch template's name alias and a key pair's id.
func (b *InMemoryBackend) OwnerKeysFor(ids []string) []string {
	out := slices.Clone(ids)

	b.mu.RLock("OwnerKeysFor")
	defer b.mu.RUnlock()

	for _, id := range ids {
		if lt, ok := b.launchTemplates.Get(id); ok && strings.HasPrefix(id, prefixLT) {
			out = append(out, ltNamePrefix+lt.Name)
		}

		if name, ok := strings.CutPrefix(id, keyNamePrefix); ok {
			for _, kp := range b.keyPairs.All() {
				if kp.Name == name {
					out = append(out, kp.KeyPairID)
				}
			}
		}
	}

	return out
}

// ReleaseResources forgets the owners of deleted ids.
func (b *InMemoryBackend) ReleaseResources(ids []string) {
	if !b.hasOwners() {
		return
	}

	b.mu.Lock("ReleaseResources")
	defer b.mu.Unlock()

	for _, id := range ids {
		delete(b.resourceOwners, id)
	}

	b.ownerCount.Store(int64(len(b.resourceOwners)))
}

// ForeignResources returns the ids among candidates that another account owns.
func (b *InMemoryBackend) ForeignResources(caller string, candidates []string) map[string]bool {
	if caller == "" || len(candidates) == 0 {
		return nil
	}

	b.mu.RLock("ForeignResources")
	defer b.mu.RUnlock()

	var out map[string]bool

	for _, id := range candidates {
		if owner, ok := b.ownerOfLocked(
			id,
		); ok && !b.visibleToLocked(caller, owner) &&
			!b.peeringAccepterLocked(caller, id) {
			if out == nil {
				out = map[string]bool{}
			}

			out[id] = true
		}
	}

	return out
}

func (b *InMemoryBackend) peeringAccepterLocked(caller, id string) bool {
	if pc, ok := b.vpcPeeringConnections.Get(id); ok {
		return pc.AccepterOwnerID == caller
	}

	if att, ok := b.tgwPeeringAttachments.Get(id); ok {
		return att.AccepterOwnerID == caller
	}

	return false
}

func (b *InMemoryBackend) ownerOfLocked(id string) (string, bool) {
	switch {
	case strings.HasPrefix(id, "i-"):
		inst, ok := b.instances.Get(id)
		if !ok {
			return "", false
		}

		return inst.OwnerID, true
	case strings.HasPrefix(id, "vol-"):
		v, ok := b.volumes.Get(id)
		if !ok {
			return "", false
		}

		return v.OwnerID, true
	}

	owner, ok := b.resourceOwners[id]

	return owner, ok
}

var paramIndexSuffix = regexp.MustCompile(`(\.\d+)+$`)

// isPayloadKey reports request keys that carry caller text (tags, descriptions, filters), never a reference.
func isPayloadKey(k string) bool {
	return strings.HasPrefix(k, "Filter.") || strings.HasPrefix(k, "Tag.") ||
		strings.Contains(k, "TagSpecification") || strings.HasSuffix(k, "Description")
}

// isPeerParam reports the peering parameters that name the other party's resource.
func isPeerParam(k string) bool { return k == "PeerVpcId" || k == "PeerTransitGatewayId" }

// requestRefs lists the scoped resource ids and names a request addresses.
func requestRefs(action string, vals url.Values) []string {
	isPG := strings.Contains(action, "PlacementGroup")

	var refs []string

	for _, k := range slices.Sorted(maps.Keys(vals)) {
		vs := vals[k]
		if isPayloadKey(k) || isPeerParam(k) || len(vs) == 0 {
			continue
		}

		v, base := vs[0], paramIndexSuffix.ReplaceAllString(k, "")

		switch {
		case base == paramKeyName || strings.HasSuffix(base, "."+paramKeyName):
			refs = append(refs, keyNamePrefix+v)
		case strings.HasSuffix(base, paramLTName):
			refs = append(refs, ltNamePrefix+v)
		case isPG && base == paramGroup:
			refs = append(refs, pgNamePrefix+v)
		default:
			if _, ok := scopedCodeFor(v); ok {
				refs = append(refs, v)
			}
		}
	}

	return refs
}

func notFoundForRef(ref string) error {
	switch {
	case strings.HasPrefix(ref, keyNamePrefix):
		return &scopedNotFoundError{
			code: ErrKeyPairNotFound.Error(),
			msg:  "The key pair '" + strings.TrimPrefix(ref, keyNamePrefix) + "' does not exist",
		}
	case strings.HasPrefix(ref, ltNamePrefix):
		return &scopedNotFoundError{
			code: "InvalidLaunchTemplateName.NotFoundException",
			msg:  strings.TrimPrefix(ref, ltNamePrefix),
		}
	case strings.HasPrefix(ref, pgNamePrefix):
		return &scopedNotFoundError{
			code: "InvalidPlacementGroup.Unknown",
			msg:  "The placement group '" + strings.TrimPrefix(ref, pgNamePrefix) + "' is unknown",
		}
	}

	code, _ := scopedCodeFor(ref)

	return &scopedNotFoundError{code: code, msg: "The ID '" + ref + "' does not exist"}
}

// checkResourceScope hides resources another account owns from by-id and by-name requests.
func (h *Handler) checkResourceScope(action string, vals url.Values) error {
	caller, s := callerOf(vals), h.accountScope()
	if caller == "" || s == nil || !s.HasResourceOwners() {
		return nil
	}

	refs := requestRefs(action, vals)
	if foreign := s.ForeignResources(caller, refs); len(foreign) > 0 {
		for _, r := range refs {
			if foreign[r] {
				return notFoundForRef(r)
			}
		}
	}

	return nil
}

// recordOwnership claims the resources a successful create minted and forgets deleted ones.
func (h *Handler) recordOwnership(action string, vals url.Values, resp any) {
	s := h.accountScope()
	if s == nil {
		return
	}

	caller := callerOf(vals)

	if caller != "" && isLaunchAction(action) {
		s.ClaimLaunchedInstances(caller, launchedRefs(vals, resp))
	}

	if kinds, ok := scopedCreates()[action]; ok && caller != "" {
		ids := mintedIDs(kinds, vals, resp)
		s.ClaimResources(caller, ids)

		for _, id := range ids {
			if strings.HasPrefix(id, prefixVPC) && !strings.HasPrefix(id, prefixVPCE) &&
				!strings.HasPrefix(id, prefixVPCEC) {
				s.ClaimVPCResources(caller, id)
			}
		}

		return
	}

	if released := releasedIDs(action, vals, resp); len(released) > 0 {
		s.ReleaseResources(released)
	}
}

// releasedIDs lists the owner entries a successful delete or release frees: only ids of the kind the action removes.
func releasedIDs(action string, vals url.Values, resp any) []string {
	kinds := deleteKinds(action)
	if len(kinds) == 0 {
		return nil
	}

	var out []string

	for _, r := range requestRefs(action, vals) {
		if refMatchesKinds(r, kinds) {
			out = append(out, r)
		}
	}

	walkStrings(reflect.ValueOf(resp), func(sv reflect.Value) {
		if v := sv.String(); refMatchesKinds(v, kinds) {
			out = append(out, v)
		}
	})

	if lt, ok := resp.(*deleteLaunchTemplateResponse); ok && lt.LaunchTemplate.Name != "" {
		out = append(out, ltNamePrefix+lt.LaunchTemplate.Name)
	}

	return out
}

func refMatchesKinds(ref string, kinds []string) bool {
	for _, k := range kinds {
		if strings.HasPrefix(ref, k) ||
			(k == keyPairIDPrefix && strings.HasPrefix(ref, keyNamePrefix)) ||
			(k == prefixLT && strings.HasPrefix(ref, ltNamePrefix)) {
			return true
		}
	}

	return false
}

// deleteKinds maps a Delete or Release action to the id kinds its matching create or allocate action mints.
func deleteKinds(action string) []string {
	base, ok := strings.CutPrefix(action, "Delete")
	verb := "Create"

	if !ok {
		if base, ok = strings.CutPrefix(action, "Release"); !ok {
			return nil
		}

		verb = "Allocate"
	}

	for _, name := range []string{base, strings.TrimSuffix(base, "s"), strings.TrimSuffix(base, "ies") + "y"} {
		if kinds, found := scopedCreates()[verb+name]; found {
			return kinds
		}
	}

	return nil
}

func mintedIDs(kinds []string, vals url.Values, resp any) []string {
	requested := map[string]bool{}

	for k, vs := range vals {
		if isPayloadKey(k) {
			continue
		}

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

		for _, k := range kinds {
			if k != pgNamePrefix && strings.HasPrefix(v, k) {
				ids = append(ids, v)
			}
		}
	})

	return append(ids, nameRefs(kinds, vals)...)
}

// nameRefs returns the by-name refs (key pair, launch template, placement group) a create request minted.
func nameRefs(kinds []string, vals url.Values) []string {
	var refs []string

	for _, k := range kinds {
		switch k {
		case keyPairIDPrefix:
			refs = appendNamed(refs, keyNamePrefix, vals.Get(paramKeyName))
		case prefixLT:
			refs = appendNamed(refs, ltNamePrefix, vals.Get(paramLTName))
		case pgNamePrefix:
			refs = appendNamed(refs, pgNamePrefix, vals.Get(paramGroup))
		}
	}

	return refs
}

func appendNamed(refs []string, prefix, name string) []string {
	if name == "" {
		return refs
	}

	return append(refs, prefix+name)
}

// walkStrings visits every string field of v, descending through pointers, structs and slices.
func walkStrings(v reflect.Value, visit func(reflect.Value)) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			walkStrings(v.Elem(), visit)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				walkStrings(v.Field(i), visit)
			}
		}
	case reflect.Slice:
		for i := range v.Len() {
			walkStrings(v.Index(i), visit)
		}
	case reflect.String:
		visit(v)
	default:
	}
}

// scopeResponse drops the Describe entries another account owns.
func (h *Handler) scopeResponse(action string, vals url.Values, resp any) {
	caller, s := callerOf(vals), h.accountScope()
	if caller == "" || s == nil || !strings.HasPrefix(action, "Describe") || resp == nil {
		return
	}

	var candidates []string

	byName := strings.Contains(action, "PlacementGroup")
	withInstances := scopesInstanceRefs(action)
	root := reflect.ValueOf(resp)
	walkStrings(root, func(sv reflect.Value) {
		if _, ok := scopedCodeFor(sv.String()); ok || (withInstances && isInstanceOrVolumeID(sv.String())) {
			candidates = append(candidates, sv.String())
		}

		if byName && sv.String() != "" {
			candidates = append(candidates, pgNamePrefix+sv.String())
		}
	})

	foreign := s.ForeignResources(caller, candidates)
	if len(foreign) == 0 {
		return
	}

	for id := range foreign {
		if name, ok := strings.CutPrefix(id, pgNamePrefix); ok {
			foreign[name] = true
		}
	}

	filterForeign(root, foreign)
}

const instanceRefActions = " DescribeTags DescribeInstanceStatus DescribeVolumeStatus DescribeVolumesModifications " +
	"DescribeInstanceCreditSpecifications "

func scopesInstanceRefs(action string) bool {
	return strings.Contains(instanceRefActions, " "+action+" ")
}

func isInstanceOrVolumeID(v string) bool {
	return strings.HasPrefix(v, "i-") || strings.HasPrefix(v, "vol-")
}

func ownsForeign(v reflect.Value, foreign map[string]bool) bool {
	for v.Kind() == reflect.Pointer && !v.IsNil() {
		v = v.Elem()
	}

	if v.Kind() != reflect.Struct {
		return false
	}

	for i := range v.NumField() {
		f := v.Field(i)
		sf := v.Type().Field(i)
		if f.Kind() == reflect.String && sf.IsExported() && !isPayloadField(sf.Name) && foreign[f.String()] {
			return true
		}
	}

	return false
}

func isPayloadField(name string) bool {
	return name == "Value" || name == "Key" || name == "Description"
}

func filterForeign(v reflect.Value, foreign map[string]bool) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			filterForeign(v.Elem(), foreign)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				filterForeign(v.Field(i), foreign)
			}
		}
	case reflect.Slice:
		if !v.CanSet() {
			return
		}

		kept := reflect.MakeSlice(v.Type(), 0, v.Len())

		for i := range v.Len() {
			if ownsForeign(v.Index(i), foreign) {
				continue
			}

			filterForeign(v.Index(i), foreign)
			kept = reflect.Append(kept, v.Index(i))
		}

		v.Set(kept)
	default:
	}
}
