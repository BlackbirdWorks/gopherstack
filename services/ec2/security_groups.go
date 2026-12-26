package ec2

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
)

// AuthorizeSecurityGroupIngress adds ingress rules to a security group.
func (b *InMemoryBackend) AuthorizeSecurityGroupIngress(
	groupID string,
	rules []SecurityGroupRule,
) error {
	_, err := b.AuthorizeSecurityGroupRules(groupID, false, rules, nil)

	return err
}

// AuthorizeSecurityGroupEgress adds egress rules to a security group.
func (b *InMemoryBackend) AuthorizeSecurityGroupEgress(
	groupID string,
	rules []SecurityGroupRule,
) error {
	_, err := b.AuthorizeSecurityGroupRules(groupID, true, rules, nil)

	return err
}

// AuthorizeSecurityGroupRules adds rules in one direction, tags each new rule
// with tags, and returns the created rules.
func (b *InMemoryBackend) AuthorizeSecurityGroupRules(
	groupID string,
	egress bool,
	rules []SecurityGroupRule,
	tags map[string]string,
) ([]*SecurityGroupRuleDetail, error) {
	limit := b.quotaLimit(quotaServiceVPC, quotaRulesPerGroup)

	b.mu.Lock("AuthorizeSecurityGroupRules")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(groupID)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, groupID)
	}

	existing := &sg.IngressRules
	if egress {
		existing = &sg.EgressRules
	}

	rules = normalizeSecurityGroupRules(rules)

	if err := validateSecurityGroupRules(*existing, rules); err != nil {
		return nil, err
	}

	if err := b.requireSourceGroupsLocked(rules); err != nil {
		return nil, err
	}

	if addExceeds(limit, len(*existing), len(rules)) {
		return nil, quotaExceeded(ErrRulesPerSecurityGroupLimitExceeded, "rules in the security group", limit)
	}

	added := withRuleIDs(rules)
	*existing = append(*existing, added...)

	out := make([]*SecurityGroupRuleDetail, 0, len(added))

	for _, r := range added {
		b.setTagsLocked(r.ID, tags)
		out = append(out, b.ruleDetailLocked(groupID, egress, r))
	}

	return out, nil
}

// RevokeSecurityGroupIngress removes matching ingress rules from a security group.
// Rules that don't match anything are reported back as unknown rather than
// silently ignored, matching the real RevokeSecurityGroupIngressOutput shape
// (Return, SecurityGroupRules, UnknownIpPermissions).
func (b *InMemoryBackend) RevokeSecurityGroupIngress(
	groupID string,
	rules []SecurityGroupRule,
) ([]*SecurityGroupRuleDetail, []SecurityGroupRule, error) {
	b.mu.Lock("RevokeSecurityGroupIngress")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(groupID)
	if !ok {
		return nil, nil, fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, groupID)
	}

	var revoked []*SecurityGroupRuleDetail
	var unknown []SecurityGroupRule

	for _, rule := range dedupRulesByKey(rules) {
		kept, removed := b.revokeMatchingLocked(groupID, false, sg.IngressRules, rule)
		if len(removed) == 0 {
			unknown = append(unknown, rule)

			continue
		}

		sg.IngressRules = kept
		revoked = append(revoked, removed...)
	}

	return revoked, unknown, nil
}

// RevokeSecurityGroupEgress removes matching egress rules from a security group,
// returning the details of the rules actually revoked. Returns
// InvalidPermission.NotFound if any requested rule does not exist.
func (b *InMemoryBackend) RevokeSecurityGroupEgress(
	groupID string,
	rules []SecurityGroupRule,
) ([]*SecurityGroupRuleDetail, error) {
	b.mu.Lock("RevokeSecurityGroupEgress")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(groupID)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, groupID)
	}

	rules = dedupRulesByKey(rules)

	for _, rule := range rules {
		if !ruleExists(sg.EgressRules, rule) {
			return nil, fmt.Errorf(
				"%w: rule not found in group %s",
				ErrNetworkInterfacePermissionNotFound,
				groupID,
			)
		}
	}

	revoked := make([]*SecurityGroupRuleDetail, 0, len(rules))

	for _, rule := range rules {
		kept, removed := b.revokeMatchingLocked(groupID, true, sg.EgressRules, rule)
		sg.EgressRules = kept
		revoked = append(revoked, removed...)
	}

	return revoked, nil
}

// dedupRulesByKey drops requested rules equal under ruleKey, keeping the first.
func dedupRulesByKey(rules []SecurityGroupRule) []SecurityGroupRule {
	seen := make(map[SecurityGroupRule]struct{}, len(rules))
	out := make([]SecurityGroupRule, 0, len(rules))

	for _, r := range rules {
		key := ruleKey(r)
		if _, dup := seen[key]; dup {
			continue
		}

		seen[key] = struct{}{}
		out = append(out, r)
	}

	return out
}

// revokeMatchingLocked removes every rule matching target (ignoring
// Description, see ruleKey) and returns the remaining rules plus the detail of
// each removed rule, dropping the removed rules' tags. Must be called with b.mu held.
func (b *InMemoryBackend) revokeMatchingLocked(
	groupID string,
	egress bool,
	rules []SecurityGroupRule,
	target SecurityGroupRule,
) ([]SecurityGroupRule, []*SecurityGroupRuleDetail) {
	key := ruleKey(target)
	kept := make([]SecurityGroupRule, 0, len(rules))

	var removed []*SecurityGroupRuleDetail

	for _, r := range rules {
		if ruleKey(r) != key {
			kept = append(kept, r)

			continue
		}

		removed = append(removed, b.ruleDetailLocked(groupID, egress, r))
		b.dropRuleLocked(r.ID)
	}

	return kept, removed
}

// AssociateSecurityGroupVpc extends a security group to an additional VPC.
func (b *InMemoryBackend) AssociateSecurityGroupVpc(
	sgID, vpcID string,
) (*SGVpcAssociationState, error) {
	if sgID == "" {
		return nil, fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}
	if vpcID == "" {
		return nil, fmt.Errorf("%w: VpcId is required", ErrInvalidParameter)
	}

	b.mu.Lock("AssociateSecurityGroupVpc")
	defer b.mu.Unlock()

	if _, ok := b.securityGroups.Get(sgID); !ok {
		return nil, fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, sgID)
	}
	if _, ok := b.vpcs.Get(vpcID); !ok {
		return nil, fmt.Errorf("%w: %s", ErrVPCNotFound, vpcID)
	}

	if b.sgVpcAssociations[sgID] == nil {
		b.sgVpcAssociations[sgID] = make(map[string]string)
	}
	b.sgVpcAssociations[sgID][vpcID] = stateAssociated

	return &SGVpcAssociationState{SGID: sgID, VPCID: vpcID, State: stateAssociated}, nil
}

// ---- DisassociateSecurityGroupVpc ----

// DisassociateSecurityGroupVpc removes a security group from a VPC.
func (b *InMemoryBackend) DisassociateSecurityGroupVpc(sgID, vpcID string) error {
	if sgID == "" {
		return fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}
	if vpcID == "" {
		return fmt.Errorf("%w: VpcId is required", ErrInvalidParameter)
	}

	b.mu.Lock("DisassociateSecurityGroupVpc")
	defer b.mu.Unlock()

	if m, ok := b.sgVpcAssociations[sgID]; ok {
		delete(m, vpcID)

		return nil
	}

	return fmt.Errorf("%w: %s is not associated with %s", ErrInvalidParameter, sgID, vpcID)
}

// ---- DescribeSecurityGroupReferences ----

// SGReference represents a reference to a security group from another VPC.
type SGReference struct {
	GroupID                string `json:"groupID,omitempty"`
	ReferencingVPCID       string `json:"referencingVPCID,omitempty"`
	VpcPeeringConnectionID string `json:"vpcPeeringConnectionID,omitempty"`
}

// DescribeSecurityGroupReferences returns cross-VPC references for the given SG IDs.
// Returns empty for SGs not referenced externally (stub-level accuracy).
func (b *InMemoryBackend) DescribeSecurityGroupReferences(sgIDs []string) []SGReference {
	b.mu.RLock("DescribeSecurityGroupReferences")
	defer b.mu.RUnlock()

	// Return references based on sg-vpc associations as proxy for cross-VPC rules.
	var out []SGReference
	filter := make(map[string]bool, len(sgIDs))
	for _, id := range sgIDs {
		filter[id] = true
	}
	for sgID, vpcMap := range b.sgVpcAssociations {
		if len(filter) > 0 && !filter[sgID] {
			continue
		}
		for vpcID := range vpcMap {
			if sg, ok := b.securityGroups.Get(sgID); ok && sg.VPCID != vpcID {
				out = append(out, SGReference{
					GroupID:          sgID,
					ReferencingVPCID: vpcID,
				})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GroupID < out[j].GroupID })

	return out
}

// ---- DescribeStaleSecurityGroups ----

// StaleSGItem is a stale security group entry.
type StaleSGItem struct {
	GroupID     string `json:"groupID,omitempty"`
	GroupName   string `json:"groupName,omitempty"`
	Description string `json:"description,omitempty"`
	VPCID       string `json:"vpcid,omitempty"`
}

// findDeletedPeerVPCsLocked returns VPC IDs with terminated peering connections to vpcID.
func (b *InMemoryBackend) findDeletedPeerVPCsLocked(vpcID string) map[string]bool {
	result := make(map[string]bool)
	for _, pc := range b.vpcPeeringConnections.All() {
		if pc.State != tgwRouteStateDeleted && pc.State != "rejected" && pc.State != "failed" {
			continue
		}
		if pc.RequesterVpcID == vpcID {
			result[pc.AccepterVpcID] = true
		} else if pc.AccepterVpcID == vpcID {
			result[pc.RequesterVpcID] = true
		}
	}

	return result
}

// hasStaleRuleLocked returns true if sg has any rule referencing a group in a deleted-peer VPC.
func (b *InMemoryBackend) hasStaleRuleLocked(
	sg *SecurityGroup,
	deletedPeerVPCs map[string]bool,
) bool {
	for _, rule := range append(sg.IngressRules, sg.EgressRules...) {
		if rule.SourceGroupID == "" {
			continue
		}
		srcSG, ok := b.securityGroups.Get(rule.SourceGroupID)
		if ok && deletedPeerVPCs[srcSG.VPCID] {
			return true
		}
	}

	return false
}

// DescribeStaleSecurityGroups returns security groups in stale peering state for the VPC.
// In this implementation, stale SGs are those with dangling VPC peering references.
func (b *InMemoryBackend) DescribeStaleSecurityGroups(vpcID string) []StaleSGItem {
	b.mu.RLock("DescribeStaleSecurityGroups")
	defer b.mu.RUnlock()

	deletedPeerVPCs := b.findDeletedPeerVPCsLocked(vpcID)

	var out []StaleSGItem
	for _, sg := range b.securityGroups.All() {
		if sg.VPCID != vpcID || !b.hasStaleRuleLocked(sg, deletedPeerVPCs) {
			continue
		}
		out = append(out, StaleSGItem{
			GroupID:     sg.ID,
			GroupName:   sg.Name,
			Description: sg.Description,
			VPCID:       sg.VPCID,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GroupID < out[j].GroupID })

	return out
}

// ---- DescribeSecurityGroupVpcAssociations ----

// SGVpcAssocItem is an entry returned by DescribeSecurityGroupVpcAssociations.
type SGVpcAssocItem struct {
	SGID         string `json:"sgid,omitempty"`
	VPCID        string `json:"vpcid,omitempty"`
	State        string `json:"state,omitempty"`
	GroupOwnerID string `json:"groupOwnerID,omitempty"`
	VPCOwnerID   string `json:"vpcOwnerID,omitempty"`
}

// DescribeSecurityGroupVpcAssociations returns SG-VPC associations for the given SG IDs.
func (b *InMemoryBackend) DescribeSecurityGroupVpcAssociations(sgIDs []string) []SGVpcAssocItem {
	b.mu.RLock("DescribeSecurityGroupVpcAssociations")
	defer b.mu.RUnlock()

	filter := make(map[string]bool, len(sgIDs))
	for _, id := range sgIDs {
		filter[id] = true
	}

	var out []SGVpcAssocItem
	for sgID, vpcMap := range b.sgVpcAssociations {
		if len(filter) > 0 && !filter[sgID] {
			continue
		}
		for vpcID, state := range vpcMap {
			out = append(out, SGVpcAssocItem{
				SGID: sgID, VPCID: vpcID, State: state,
				GroupOwnerID: b.AccountID, VPCOwnerID: b.AccountID,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SGID != out[j].SGID {
			return out[i].SGID < out[j].SGID
		}

		return out[i].VPCID < out[j].VPCID
	})

	return out
}

// ---- ModifyVpcTenancy ----

// GetSecurityGroupsForVpc returns security groups associated with a VPC.
func (b *InMemoryBackend) GetSecurityGroupsForVpc(vpcID string) ([]SecurityGroupForVpcItem, error) {
	if vpcID == "" {
		return nil, fmt.Errorf("%w: VpcId is required", ErrInvalidParameter)
	}

	b.mu.RLock("GetSecurityGroupsForVpc")
	defer b.mu.RUnlock()

	var out []SecurityGroupForVpcItem
	for _, sg := range b.securityGroups.All() {
		if sg.VPCID == vpcID {
			out = append(out, SecurityGroupForVpcItem{
				GroupID:     sg.ID,
				GroupName:   sg.Name,
				Description: sg.Description,
				VPCID:       sg.VPCID,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GroupID < out[j].GroupID })

	return out, nil
}

// ---- ReplaceRoute ----

// UpdateSecurityGroupRuleDescriptionsIngress updates descriptions of ingress rules.
func (b *InMemoryBackend) UpdateSecurityGroupRuleDescriptionsIngress(
	groupID string,
	updates []SecurityGroupRule,
) error {
	if groupID == "" {
		return fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}

	b.mu.Lock("UpdateSecurityGroupRuleDescriptionsIngress")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(groupID)
	if !ok {
		return fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, groupID)
	}

	applyRuleDescriptions(sg.IngressRules, updates)

	return nil
}

// UpdateSecurityGroupRuleDescriptionsEgress updates descriptions of egress rules.
func (b *InMemoryBackend) UpdateSecurityGroupRuleDescriptionsEgress(
	groupID string,
	updates []SecurityGroupRule,
) error {
	if groupID == "" {
		return fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}

	b.mu.Lock("UpdateSecurityGroupRuleDescriptionsEgress")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(groupID)
	if !ok {
		return fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, groupID)
	}

	applyRuleDescriptions(sg.EgressRules, updates)

	return nil
}

// applyRuleDescriptions sets Description on each stored rule whose identity
// (protocol/ports/CIDR/source-group — see ruleKey) matches an incoming
// update, ignoring the incoming rule's own Description for matching purposes.
func applyRuleDescriptions(stored []SecurityGroupRule, updates []SecurityGroupRule) {
	for i := range stored {
		key := ruleKey(stored[i])

		for _, u := range updates {
			if ruleKey(u) == key {
				stored[i].Description = u.Description
			}
		}
	}
}

// ---- Volume recycle bin ----

// DescribeSecurityGroupRules returns all ingress and egress rules for the given group.
func (b *InMemoryBackend) DescribeSecurityGroupRules(
	groupID string,
) ([]*SecurityGroupRuleDetail, error) {
	return b.DescribeSecurityGroupRulesForGroups([]string{groupID})
}

// DescribeSecurityGroupRulesForGroups returns the rules of the given groups, or
// of every group (ordered by ID) when groupIDs is empty, under one read lock.
// An unknown requested group fails the call.
func (b *InMemoryBackend) DescribeSecurityGroupRulesForGroups(
	groupIDs []string,
) ([]*SecurityGroupRuleDetail, error) {
	if slices.Contains(groupIDs, "") {
		return nil, fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}

	b.mu.RLock("DescribeSecurityGroupRulesForGroups")
	defer b.mu.RUnlock()

	var groups []*SecurityGroup

	if len(groupIDs) == 0 {
		groups = b.securityGroups.All()
		slices.SortFunc(groups, func(x, y *SecurityGroup) int { return strings.Compare(x.ID, y.ID) })
	}

	seen := make(map[string]struct{}, len(groupIDs))

	for _, id := range groupIDs {
		if _, dup := seen[id]; dup {
			continue
		}

		seen[id] = struct{}{}

		sg, ok := b.securityGroups.Get(id)
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, id)
		}

		groups = append(groups, sg)
	}

	var out []*SecurityGroupRuleDetail

	for _, sg := range groups {
		for _, r := range sg.IngressRules {
			out = append(out, b.ruleDetailLocked(sg.ID, false, r))
		}

		for _, r := range sg.EgressRules {
			out = append(out, b.ruleDetailLocked(sg.ID, true, r))
		}
	}

	return out, nil
}

// requireSourceGroupsLocked rejects rules referencing an unknown security group owned by this account.
func (b *InMemoryBackend) requireSourceGroupsLocked(rules []SecurityGroupRule) error {
	for _, r := range rules {
		if r.SourceGroupID == "" || (r.SourceGroupOwnerID != "" && r.SourceGroupOwnerID != b.AccountID) {
			continue
		}

		if _, ok := b.securityGroups.Get(r.SourceGroupID); !ok {
			return fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, r.SourceGroupID)
		}
	}

	return nil
}

// withRuleIDs returns a copy of rules with a stable ID assigned to each rule lacking one.
func withRuleIDs(rules []SecurityGroupRule) []SecurityGroupRule {
	out := make([]SecurityGroupRule, len(rules))
	copy(out, rules)

	for i := range out {
		if out[i].ID == "" {
			out[i].ID = newSecurityGroupRuleID()
		}
	}

	return out
}

func (r SecurityGroupRule) detail(groupID string, egress bool, ruleID string) *SecurityGroupRuleDetail {
	from, to := r.FromPort, r.ToPort
	if isAllProtocol(r.Protocol) {
		from, to = allPortsSentinel, allPortsSentinel
	}

	return &SecurityGroupRuleDetail{
		SecurityGroupRuleID: ruleID,
		GroupID:             groupID,
		Protocol:            r.Protocol,
		CIDRIPv4:            r.IPRange,
		CIDRIPv6:            r.IPv6Range,
		PrefixListID:        r.PrefixListID,
		ReferencedGroupID:   r.SourceGroupID,
		ReferencedGroupUser: r.SourceGroupOwnerID,
		Description:         r.Description,
		FromPort:            from,
		ToPort:              to,
		IsEgress:            egress,
	}
}

// ruleDetailLocked builds the wire-facing record for r, including its tags.
// Must be called with b.mu held.
func (b *InMemoryBackend) ruleDetailLocked(groupID string, egress bool, r SecurityGroupRule) *SecurityGroupRuleDetail {
	d := r.detail(groupID, egress, r.ID)
	d.SecurityGroupRuleARN = arn.Build("ec2", b.Region, b.AccountID, "security-group-rule/"+r.ID)

	if t := b.tags[r.ID]; len(t) > 0 {
		d.Tags = maps.Clone(t)
	}

	return d
}

// dropRuleLocked discards the tags of a removed rule. Must be called with b.mu held.
func (b *InMemoryBackend) dropRuleLocked(ruleID string) {
	delete(b.tags, ruleID)
}

// dropGroupRuleTagsLocked discards the tags of every rule of a deleted group.
// Must be called with b.mu held.
func (b *InMemoryBackend) dropGroupRuleTagsLocked(sg *SecurityGroup) {
	for _, r := range sg.IngressRules {
		b.dropRuleLocked(r.ID)
	}

	for _, r := range sg.EgressRules {
		b.dropRuleLocked(r.ID)
	}
}

// securityGroupRuleExistsLocked reports whether id names a stored rule.
// Must be called with b.mu held.
func (b *InMemoryBackend) securityGroupRuleExistsLocked(id string) bool {
	if !strings.HasPrefix(id, securityGroupRuleIDPrefix) {
		return false
	}

	for _, sg := range b.securityGroups.All() {
		if _, _, found := findRuleLocked(sg, id); found {
			return true
		}
	}

	return false
}

// assignLegacyRuleIDsLocked gives rules restored from a snapshot that predates
// stored rule IDs the positional ID earlier versions reported, so IDs clients
// already hold stay valid and no longer shift when a sibling rule is revoked.
// Must be called with b.mu held.
func (b *InMemoryBackend) assignLegacyRuleIDsLocked() {
	for _, sg := range b.securityGroups.All() {
		sg.IngressRules = normalizeSecurityGroupRules(sg.IngressRules)
		sg.EgressRules = normalizeSecurityGroupRules(sg.EgressRules)

		for i := range sg.IngressRules {
			if sg.IngressRules[i].ID == "" {
				sg.IngressRules[i].ID = fmt.Sprintf("sgr-%s-in-%d", sg.ID, i)
			}
		}

		for i := range sg.EgressRules {
			if sg.EgressRules[i].ID == "" {
				sg.EgressRules[i].ID = fmt.Sprintf("sgr-%s-out-%d", sg.ID, i)
			}
		}
	}
}

// defaultGroupEgressRuleID is the stable id of the allow-all egress rule on
// the seeded default security group.
const defaultGroupEgressRuleID = "sgr-0defa17e9e6000001"

func seededDefaultEgressRules() []SecurityGroupRule {
	return []SecurityGroupRule{{ID: defaultGroupEgressRuleID, Protocol: "-1", IPRange: cidrAllIPv4}}
}

// findRuleLocked locates the rule with ruleID in sg, returning its direction and index.
func findRuleLocked(sg *SecurityGroup, ruleID string) (bool, int, bool) {
	for i, r := range sg.IngressRules {
		if r.ID == ruleID {
			return false, i, true
		}
	}

	for i, r := range sg.EgressRules {
		if r.ID == ruleID {
			return true, i, true
		}
	}

	return false, 0, false
}

// RevokeSecurityGroupRulesByID removes the rules with the given IDs from one
// direction of a group (RevokeSecurityGroupIngress/Egress SecurityGroupRuleIds),
// returning the removed rules. An ID that is not a rule of that direction fails
// the whole call and removes nothing.
func (b *InMemoryBackend) RevokeSecurityGroupRulesByID(
	groupID string,
	egress bool,
	ruleIDs []string,
) ([]*SecurityGroupRuleDetail, error) {
	b.mu.Lock("RevokeSecurityGroupRulesByID")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(groupID)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, groupID)
	}

	rules := &sg.IngressRules
	if egress {
		rules = &sg.EgressRules
	}

	ruleIDs = slices.Compact(slices.Sorted(slices.Values(ruleIDs)))
	revoked := make([]*SecurityGroupRuleDetail, 0, len(ruleIDs))

	for _, id := range ruleIDs {
		i := slices.IndexFunc(*rules, func(r SecurityGroupRule) bool { return r.ID == id })
		if i < 0 {
			return nil, fmt.Errorf("%w: %s", ErrSecurityGroupRuleNotFound, id)
		}

		revoked = append(revoked, b.ruleDetailLocked(groupID, egress, (*rules)[i]))
	}

	*rules = slices.DeleteFunc(slices.Clone(*rules), func(r SecurityGroupRule) bool {
		return slices.Contains(ruleIDs, r.ID)
	})

	for _, id := range ruleIDs {
		b.dropRuleLocked(id)
	}

	return revoked, nil
}

// DescribeSecurityGroupRulesByIDs returns the security group rules matching
// ruleIDs, searching every group (aws_vpc_security_group_ingress_rule and
// egress_rule read back by SecurityGroupRuleId alone).
func (b *InMemoryBackend) DescribeSecurityGroupRulesByIDs(ruleIDs []string) ([]*SecurityGroupRuleDetail, error) {
	want := make(map[string]struct{}, len(ruleIDs))
	for _, id := range ruleIDs {
		want[id] = struct{}{}
	}

	b.mu.RLock("DescribeSecurityGroupRulesByIDs")
	defer b.mu.RUnlock()

	out := make([]*SecurityGroupRuleDetail, 0, len(ruleIDs))

	for _, sg := range b.securityGroups.All() {
		out = append(out, b.matchingRuleDetails(sg, want)...)
	}

	return out, nil
}

func (b *InMemoryBackend) matchingRuleDetails(sg *SecurityGroup, want map[string]struct{}) []*SecurityGroupRuleDetail {
	var out []*SecurityGroupRuleDetail

	collect := func(rules []SecurityGroupRule, egress bool) {
		for _, r := range rules {
			if _, ok := want[r.ID]; !ok {
				continue
			}

			out = append(out, b.ruleDetailLocked(sg.ID, egress, r))
		}
	}

	collect(sg.IngressRules, false)
	collect(sg.EgressRules, true)

	return out
}

// ModifySecurityGroupRules updates existing rules in place by
// SecurityGroupRuleId, matching the real operation -- distinct from
// Authorize/RevokeSecurityGroup{Ingress,Egress}, which add/remove whole
// rules. An unrecognized SecurityGroupRuleId reports
// ErrSecurityGroupRuleNotFound rather than being silently ignored.
func (b *InMemoryBackend) ModifySecurityGroupRules(
	groupID string,
	updates []SecurityGroupRuleUpdate,
) error {
	if groupID == "" {
		return fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}

	if len(updates) == 0 {
		return fmt.Errorf("%w: SecurityGroupRules is required", ErrInvalidParameter)
	}

	b.mu.Lock("ModifySecurityGroupRules")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(groupID)
	if !ok {
		return fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, groupID)
	}

	planned, err := planRuleUpdatesLocked(sg, updates)
	if err != nil {
		return err
	}

	sg.IngressRules, sg.EgressRules = planned.ingress, planned.egress

	return nil
}

type plannedRules struct {
	ingress []SecurityGroupRule
	egress  []SecurityGroupRule
}

// planRuleUpdatesLocked applies updates to copies of sg's rule slices and
// rejects the batch if any updated rule is invalid or equals another rule in
// its direction. sg is not changed.
func planRuleUpdatesLocked(sg *SecurityGroup, updates []SecurityGroupRuleUpdate) (plannedRules, error) {
	for _, u := range updates {
		if _, _, found := findRuleLocked(sg, u.SecurityGroupRuleID); !found {
			return plannedRules{}, fmt.Errorf("%w: %s", ErrSecurityGroupRuleNotFound, u.SecurityGroupRuleID)
		}
	}

	plan := plannedRules{ingress: slices.Clone(sg.IngressRules), egress: slices.Clone(sg.EgressRules)}
	updated := make([]SecurityGroupRule, 0, len(updates))

	for _, u := range updates {
		egress, idx, _ := findRuleLocked(sg, u.SecurityGroupRuleID)

		rules := plan.ingress
		if egress {
			rules = plan.egress
		}

		next := normalizeSecurityGroupRule(SecurityGroupRule{
			ID:            u.SecurityGroupRuleID,
			Protocol:      u.Protocol,
			IPRange:       u.CIDRIPv4,
			IPv6Range:     u.CIDRIPv6,
			PrefixListID:  u.PrefixListID,
			SourceGroupID: u.ReferencedGroupID,
			Description:   u.Description,
			FromPort:      u.FromPort,
			ToPort:        u.ToPort,
		})
		if prev := rules[idx]; prev.SourceGroupID == next.SourceGroupID {
			next.SourceGroupOwnerID = prev.SourceGroupOwnerID
		}

		if err := validateSecurityGroupRule(next); err != nil {
			return plannedRules{}, err
		}

		rules[idx] = next
		updated = append(updated, next)
	}

	for _, u := range updated {
		rules := plan.ingress
		if egress, _, _ := findRuleLocked(sg, u.ID); egress {
			rules = plan.egress
		}

		key, n := ruleKey(u), 0

		for _, r := range rules {
			if ruleKey(r) == key {
				n++
			}
		}

		if n > 1 {
			return plannedRules{}, fmt.Errorf("%w: the specified rule already exists", ErrDuplicatePermission)
		}
	}

	return plan, nil
}

// ---- Launch template delete + versions ----

// DescribeSecurityGroups returns security groups, optionally filtered by IDs.
// When ids are provided, lookups are O(len(ids)) via the security-group map
// rather than scanning every group in the backend.
func (b *InMemoryBackend) DescribeSecurityGroups(ids []string) []*SecurityGroup {
	b.mu.RLock("DescribeSecurityGroups")
	defer b.mu.RUnlock()

	if len(ids) > 0 {
		out := make([]*SecurityGroup, 0, len(ids))

		for _, id := range ids {
			sg, ok := b.securityGroups.Get(id)
			if !ok {
				continue
			}

			cp := *sg
			out = append(out, &cp)
		}

		return out
	}

	out := make([]*SecurityGroup, 0, b.securityGroups.Len())

	for _, sg := range b.securityGroups.All() {
		cp := *sg
		out = append(out, &cp)
	}

	return out
}

// CreateSecurityGroup creates a new security group and returns its ID.
func (b *InMemoryBackend) CreateSecurityGroup(
	name, description, vpcID string,
) (*SecurityGroup, error) {
	return b.CreateSecurityGroupWithID("", name, description, vpcID)
}

// CreateSecurityGroupWithID is CreateSecurityGroup with an optional pinned group ID.
func (b *InMemoryBackend) CreateSecurityGroupWithID(
	pinnedID, name, description, vpcID string,
) (*SecurityGroup, error) {
	if name == "" {
		return nil, fmt.Errorf("%w: GroupName is required", ErrInvalidParameter)
	}

	limit := b.quotaLimit(quotaServiceVPC, quotaSecurityGroups)

	b.mu.Lock("CreateSecurityGroup")
	defer b.mu.Unlock()

	if vpcID != "" {
		if _, ok := b.vpcs.Get(vpcID); !ok {
			return nil, fmt.Errorf("%w: %s", ErrVPCNotFound, vpcID)
		}
	}

	for _, sg := range b.securityGroups.All() {
		if sg.Name == name && sg.VPCID == vpcID {
			return nil, fmt.Errorf(
				"%w: group named %s already exists in VPC %s",
				ErrDuplicateSGName,
				name,
				vpcID,
			)
		}
	}

	if limit.Reached(len(b.securityGroups.All())) {
		return nil, quotaExceeded(ErrSecurityGroupLimitExceeded, "security groups", limit)
	}

	id := newSecurityGroupID()
	if pinnedID != "" {
		if err := validatePinnedEC2ID(pinnedID, "sg-"); err != nil {
			return nil, err
		}

		if _, exists := b.securityGroups.Get(pinnedID); exists {
			return nil, fmt.Errorf("%w: security group %s already exists", ErrDuplicateSGName, pinnedID)
		}

		id = pinnedID
	}

	sg := &SecurityGroup{
		ID:          id,
		Name:        name,
		Description: description,
		VPCID:       vpcID,
		ARN:         arn.Build("ec2", b.Region, b.AccountID, "security-group/"+id),
		// Real AWS creates new security groups with a default allow-all egress rule.
		EgressRules: []SecurityGroupRule{
			{ID: newSecurityGroupRuleID(), Protocol: "-1", IPRange: cidrAllIPv4},
		},
	}
	b.securityGroups.Put(sg)
	b.indexSGLocked(id, vpcID)

	return sg, nil
}

// securityGroupDependencyViolationLocked returns a DependencyViolation error
// if sg is still attached to an instance or referenced by another security
// group's rules in the same VPC. Must be called with b.mu held.
func (b *InMemoryBackend) securityGroupDependencyViolationLocked(sg *SecurityGroup) error {
	for _, inst := range b.instances.All() {
		if inst.State == StateTerminated {
			continue
		}

		if slices.Contains(inst.SecurityGroups, sg.ID) {
			return fmt.Errorf(
				"%w: the security group %s has dependencies (instance %s) and cannot be deleted",
				ErrDependencyViolation, sg.ID, inst.ID,
			)
		}
	}

	for _, other := range b.securityGroups.All() {
		if other.ID == sg.ID || other.VPCID != sg.VPCID {
			continue
		}

		if securityGroupRulesReference(other.IngressRules, sg.ID) ||
			securityGroupRulesReference(other.EgressRules, sg.ID) {
			return fmt.Errorf(
				"%w: the security group %s has dependencies (security group %s) and cannot be deleted",
				ErrDependencyViolation, sg.ID, other.ID,
			)
		}
	}

	return nil
}

func securityGroupRulesReference(rules []SecurityGroupRule, sgID string) bool {
	for _, rule := range rules {
		if rule.SourceGroupID == sgID {
			return true
		}
	}

	return false
}

// DeleteSecurityGroup removes a security group by ID.
func (b *InMemoryBackend) DeleteSecurityGroup(id string) error {
	b.mu.Lock("DeleteSecurityGroup")
	defer b.mu.Unlock()

	sg, ok := b.securityGroups.Get(id)
	if !ok {
		return fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, id)
	}

	if err := b.securityGroupDependencyViolationLocked(sg); err != nil {
		return err
	}

	b.deindexSGLocked(id, sg.VPCID)
	b.dropGroupRuleTagsLocked(sg)
	b.securityGroups.Delete(id)
	delete(b.tags, id)
	delete(b.sgVpcAssociations, id)

	return nil
}

// maxSecurityGroupsPerNetworkInterface and maxRulesPerSecurityGroupPerInterface are AWS's
// default VPC quotas (docs.aws.amazon.com/vpc/latest/userguide/amazon-vpc-limits.html#vpc-limits-security-groups):
// up to 5 security groups per network interface, and the sum of inbound + outbound rules
// across all of them capped at 60.
const (
	maxSecurityGroupsPerNetworkInterface = 5
	maxRulesPerSecurityGroupPerInterface = 60
)

// ValidateSecurityGroupQuotasForInterface checks whether the given security groups can be
// associated with a single network interface without exceeding the per-interface quotas
// (api_op_ValidateSecurityGroupQuotasForInterface.go). Returns nil if they fit; otherwise the
// specific quota violation, mapped to the generic InvalidParameterValue code -- no dedicated
// typed exception for either quota is confirmed in the pinned SDK.
func (b *InMemoryBackend) ValidateSecurityGroupQuotasForInterface(groupIDs []string) error {
	if len(groupIDs) == 0 {
		return fmt.Errorf("%w: SecurityGroupId is required", ErrInvalidParameter)
	}

	seen := make(map[string]bool, len(groupIDs))
	for _, id := range groupIDs {
		if seen[id] {
			return fmt.Errorf("%w: duplicate security group id %s", ErrInvalidParameter, id)
		}

		seen[id] = true
	}

	if len(groupIDs) > maxSecurityGroupsPerNetworkInterface {
		return fmt.Errorf(
			"%w: cannot associate more than %d security groups with a single network interface",
			ErrInvalidParameter, maxSecurityGroupsPerNetworkInterface,
		)
	}

	b.mu.RLock("ValidateSecurityGroupQuotasForInterface")
	defer b.mu.RUnlock()

	totalRules := 0

	for _, id := range groupIDs {
		sg, ok := b.securityGroups.Get(id)
		if !ok {
			return fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, id)
		}

		totalRules += len(sg.IngressRules) + len(sg.EgressRules)
	}

	if totalRules > maxRulesPerSecurityGroupPerInterface {
		return fmt.Errorf(
			"%w: the %d combined rules across the specified security groups exceed the %d allowed per network interface",
			ErrInvalidParameter,
			totalRules,
			maxRulesPerSecurityGroupPerInterface,
		)
	}

	return nil
}
