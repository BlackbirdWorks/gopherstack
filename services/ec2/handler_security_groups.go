package ec2

import (
	"encoding/xml"
	"fmt"
	"net/url"
	"slices"
	"strings"

	tagspkg "github.com/blackbirdworks/gopherstack/pkgs/tags"
)

// associateSGVpcResponse matches AssociateSecurityGroupVpcOutput
// (ec2@v1.319.1 api_op_AssociateSecurityGroupVpc.go / deserializers.go,
// awsEc2query_deserializeOpDocumentAssociateSecurityGroupVpcOutput): a flat
// <state> scalar, not a nested element. The real deserializer reads it via
// decoder.Value(), which fails outright ("expected value for state element,
// got xml.StartElement") if <state> contains a child element instead of text.
type associateSGVpcResponse struct {
	XMLName   xml.Name `xml:"AssociateSecurityGroupVpcResponse"`
	Xmlns     string   `xml:"xmlns,attr"`
	RequestID string   `xml:"requestId"`
	State     string   `xml:"state"`
}

// sgVpcAssocStateDisassociated is the terminal state this backend reports
// immediately after DisassociateSecurityGroupVpc, since it drops the
// association synchronously rather than modeling the real API's transient
// "disassociating" state.
const sgVpcAssocStateDisassociated = "disassociated"

// disassociateSGVpcResponse matches DisassociateSecurityGroupVpcOutput
// (ec2@v1.319.1 api_op_DisassociateSecurityGroupVpc.go): a flat <state>
// scalar, unlike AssociateSecurityGroupVpcOutput's element name being the
// same but this op has no Return field at all.
type disassociateSGVpcResponse struct {
	XMLName   xml.Name `xml:"DisassociateSecurityGroupVpcResponse"`
	Xmlns     string   `xml:"xmlns,attr"`
	RequestID string   `xml:"requestId"`
	State     string   `xml:"state"`
}

type sgReferenceItem struct {
	GroupID                string `xml:"groupId"`
	ReferencingVpcID       string `xml:"referencingVpcId"`
	VpcPeeringConnectionID string `xml:"vpcPeeringConnectionId,omitempty"`
}

type describeSecurityGroupReferencesResponse struct {
	XMLName                   xml.Name `xml:"DescribeSecurityGroupReferencesResponse"`
	RequestID                 string   `xml:"requestId"`
	SecurityGroupReferenceSet struct {
		Items []sgReferenceItem `xml:"item"`
	} `xml:"securityGroupReferenceSet"`
}

type staleSGItem struct {
	GroupID     string `xml:"groupId"`
	GroupName   string `xml:"groupName"`
	Description string `xml:"description"`
	VpcID       string `xml:"vpcId"`
}

type describeStaleSecurityGroupsResponse struct {
	XMLName               xml.Name `xml:"DescribeStaleSecurityGroupsResponse"`
	RequestID             string   `xml:"requestId"`
	NextToken             string   `xml:"nextToken,omitempty"`
	StaleSecurityGroupSet struct {
		Items []staleSGItem `xml:"item"`
	} `xml:"staleSecurityGroupSet"`
}

type sgVpcAssocItem struct {
	GroupID      string `xml:"groupId"`
	GroupOwnerID string `xml:"groupOwnerId,omitempty"`
	VpcID        string `xml:"vpcId"`
	VpcOwnerID   string `xml:"vpcOwnerId,omitempty"`
	State        string `xml:"state"`
}

type describeSecurityGroupVpcAssociationsResponse struct {
	XMLName                        xml.Name `xml:"DescribeSecurityGroupVpcAssociationsResponse"`
	RequestID                      string   `xml:"requestId"`
	NextToken                      string   `xml:"nextToken,omitempty"`
	SecurityGroupVpcAssociationSet struct {
		Items []sgVpcAssocItem `xml:"item"`
	} `xml:"securityGroupVpcAssociationSet"`
}

func (h *Handler) handleAssociateSecurityGroupVpc(vals url.Values, reqID string) (any, error) {
	sgID := vals.Get("GroupId")
	vpcID := vals.Get("VpcId")
	result, err := h.Backend.AssociateSecurityGroupVpc(sgID, vpcID)
	if err != nil {
		return nil, err
	}

	return &associateSGVpcResponse{
		Xmlns:     ec2XMLNS,
		RequestID: reqID,
		State:     result.State,
	}, nil
}

func (h *Handler) handleDisassociateSecurityGroupVpc(vals url.Values, reqID string) (any, error) {
	sgID := vals.Get("GroupId")
	vpcID := vals.Get("VpcId")
	if err := h.Backend.DisassociateSecurityGroupVpc(sgID, vpcID); err != nil {
		return nil, err
	}

	return &disassociateSGVpcResponse{
		Xmlns:     ec2XMLNS,
		RequestID: reqID,
		State:     sgVpcAssocStateDisassociated,
	}, nil
}

func (h *Handler) handleDescribeSecurityGroupReferences(
	vals url.Values,
	reqID string,
) (any, error) {
	sgIDs := parseMemberList(vals, "GroupId")
	refs := h.Backend.DescribeSecurityGroupReferences(sgIDs)

	resp := &describeSecurityGroupReferencesResponse{RequestID: reqID}
	for _, ref := range refs {
		resp.SecurityGroupReferenceSet.Items = append(
			resp.SecurityGroupReferenceSet.Items,
			sgReferenceItem{
				GroupID:                ref.GroupID,
				ReferencingVpcID:       ref.ReferencingVPCID,
				VpcPeeringConnectionID: ref.VpcPeeringConnectionID,
			},
		)
	}

	return resp, nil
}

func (h *Handler) handleDescribeStaleSecurityGroups(vals url.Values, reqID string) (any, error) {
	vpcID := vals.Get("VpcId")
	if vpcID == "" {
		return nil, fmt.Errorf("%w: VpcId is required", ErrInvalidParameter)
	}
	stale := h.Backend.DescribeStaleSecurityGroups(vpcID)

	maxResults, offset, err := parseEC2Pagination(
		vals,
		ec2PageMinDefault,
		ec2PageMaxDefault,
		ec2PageMaxDefault,
	)
	if err != nil {
		return nil, err
	}

	var nextToken string
	stale, nextToken = pageSlice(stale, offset, maxResults)

	resp := &describeStaleSecurityGroupsResponse{RequestID: reqID, NextToken: nextToken}
	for _, sg := range stale {
		resp.StaleSecurityGroupSet.Items = append(resp.StaleSecurityGroupSet.Items, staleSGItem{
			GroupID:     sg.GroupID,
			GroupName:   sg.GroupName,
			Description: sg.Description,
			VpcID:       sg.VPCID,
		})
	}

	return resp, nil
}

func (h *Handler) handleDescribeSecurityGroupVpcAssociations(
	vals url.Values,
	reqID string,
) (any, error) {
	sgIDs := parseMemberList(vals, "GroupId")
	assocs := applySGVpcAssociationFilters(h.Backend.DescribeSecurityGroupVpcAssociations(sgIDs), parseEC2Filters(vals))

	maxResults, offset, err := parseEC2Pagination(
		vals,
		ec2PageMinDefault,
		ec2PageMaxDefault,
		ec2PageMaxDefault,
	)
	if err != nil {
		return nil, err
	}

	var nextToken string
	assocs, nextToken = pageSlice(assocs, offset, maxResults)

	resp := &describeSecurityGroupVpcAssociationsResponse{RequestID: reqID, NextToken: nextToken}
	for _, a := range assocs {
		resp.SecurityGroupVpcAssociationSet.Items = append(
			resp.SecurityGroupVpcAssociationSet.Items,
			sgVpcAssocItem{
				GroupID:      a.SGID,
				GroupOwnerID: a.GroupOwnerID,
				VpcID:        a.VPCID,
				VpcOwnerID:   a.VPCOwnerID,
				State:        a.State,
			},
		)
	}

	return resp, nil
}

type getSecurityGroupsForVpcResponse struct {
	XMLName                xml.Name `xml:"GetSecurityGroupsForVpcResponse"`
	RequestID              string   `xml:"requestId"`
	NextToken              string   `xml:"nextToken,omitempty"`
	SecurityGroupForVpcSet struct {
		Items []sgForVpcItem `xml:"item"`
	} `xml:"securityGroupForVpcSet"`
}

type recycleBinVolumeItem struct {
	VolumeID string `xml:"volumeId"`
}

func (h *Handler) handleGetSecurityGroupsForVpc(vals url.Values, reqID string) (any, error) {
	vpcID := vals.Get("VpcId")
	sgs, err := h.Backend.GetSecurityGroupsForVpc(vpcID)
	if err != nil {
		return nil, err
	}

	sgs = applySecurityGroupForVpcFilters(sgs, parseEC2Filters(vals), h.AccountID)

	maxResults, offset, err := parseEC2Pagination(
		vals,
		ec2PageMinDefault,
		ec2PageMaxDefault,
		ec2PageMaxDefault,
	)
	if err != nil {
		return nil, err
	}

	var nextToken string
	sgs, nextToken = pageSlice(sgs, offset, maxResults)

	resp := &getSecurityGroupsForVpcResponse{RequestID: reqID, NextToken: nextToken}
	for _, sg := range sgs {
		resp.SecurityGroupForVpcSet.Items = append(resp.SecurityGroupForVpcSet.Items, sgForVpcItem{
			GroupID:     sg.GroupID,
			GroupName:   sg.GroupName,
			Description: sg.Description,
		})
	}

	return resp, nil
}

func (h *Handler) handleUpdateSGRuleDescriptionsIngress(
	vals url.Values,
	reqID string,
) (any, error) {
	groupID, err := h.resolveSecurityGroupID(vals)
	if err != nil {
		return nil, err
	}

	rules := parseIPPermissions(vals)

	if err = h.Backend.UpdateSecurityGroupRuleDescriptionsIngress(groupID, rules); err != nil {
		return nil, err
	}

	return &stubResponse{
		XMLName:   xml.Name{Local: "UpdateSecurityGroupRuleDescriptionsIngressResponse"},
		RequestID: reqID,
		Return:    true,
	}, nil
}

func (h *Handler) handleUpdateSGRuleDescriptionsEgress(vals url.Values, reqID string) (any, error) {
	groupID, err := h.resolveSecurityGroupID(vals)
	if err != nil {
		return nil, err
	}

	rules := parseIPPermissions(vals)

	if err = h.Backend.UpdateSecurityGroupRuleDescriptionsEgress(groupID, rules); err != nil {
		return nil, err
	}

	return &stubResponse{
		XMLName:   xml.Name{Local: "UpdateSecurityGroupRuleDescriptionsEgressResponse"},
		RequestID: reqID,
		Return:    true,
	}, nil
}

func (h *Handler) handleDescribeSecurityGroupRules(vals url.Values, reqID string) (any, error) {
	// DescribeSecurityGroupRulesInput carries no top-level GroupId — the real
	// client sends it as Filter.N.Name=group-id / Filter.N.Value.M, not
	// Filter.1.Value (which is never a valid key: AWS query-list values are
	// always indexed).
	filters := parseEC2Filters(vals)

	// aws_vpc_security_group_ingress_rule/egress_rule read a single rule
	// back by ID alone (SecurityGroupRuleId.N, or the equivalent
	// security-group-rule-id filter) with no GroupId -- requiring GroupId
	// unconditionally broke that read with "GroupId is required".
	ruleIDs := parseMemberList(vals, "SecurityGroupRuleId")
	ruleIDs = append(ruleIDs, filters["security-group-rule-id"]...)

	var rules []*SecurityGroupRuleDetail

	if len(ruleIDs) > 0 {
		var err error

		rules, err = h.Backend.DescribeSecurityGroupRulesByIDs(ruleIDs)
		if err != nil {
			return nil, err
		}
	} else {
		groupIDs := filters["group-id"]
		if len(groupIDs) == 0 {
			all := h.Backend.DescribeSecurityGroups(nil)
			slices.SortFunc(all, func(x, y *SecurityGroup) int { return strings.Compare(x.ID, y.ID) })

			for _, sg := range all {
				groupIDs = append(groupIDs, sg.ID)
			}
		}

		for _, groupID := range groupIDs {
			groupRules, err := h.Backend.DescribeSecurityGroupRules(groupID)
			if err != nil {
				return nil, err
			}

			rules = append(rules, groupRules...)
		}
	}

	rules = applySecurityGroupRuleFilters(rules, filters)

	maxResults, offset, err := parseEC2Pagination(
		vals, ec2PageMinSecurityGroupRules, ec2PageMaxDefault, ec2PageMaxDefault,
	)
	if err != nil {
		return nil, err
	}

	var nextToken string
	rules, nextToken = pageSlice(rules, offset, maxResults)

	items := sgRuleDetailItemsFrom(rules)

	return &describeSecurityGroupRulesResponse{
		Xmlns:     ec2XMLNS,
		RequestID: reqID,
		NextToken: nextToken,
		Rules:     sgRuleDetailSet{Items: items},
	}, nil
}

// handleModifySecurityGroupRules requires SecurityGroupRules (api_op_
// ModifySecurityGroupRules.go: "This member is required"). Pre-fix this
// handler read an "Egress" flag and IpPermissions.N.* that do not exist on
// the real input at all (that shape belongs to Authorize/RevokeSecurityGroup
// {Ingress,Egress}) and replaced the group's ENTIRE ingress or egress rule
// set, discarding every rule not in the request -- a fabricated shape, not a
// missing field. The real op targets individual existing rules by
// SecurityGroupRuleId (wire key "SecurityGroupRule.N.SecurityGroupRuleId" /
// "SecurityGroupRule.N.SecurityGroupRule.{CidrIpv4,Description,FromPort,
// IpProtocol,ReferencedGroupId,ToPort}", serializers.go:
// awsEc2query_serializeOpDocumentModifySecurityGroupRulesInput).
func (h *Handler) handleModifySecurityGroupRules(vals url.Values, reqID string) (any, error) {
	groupID := vals.Get("GroupId")

	var updates []SecurityGroupRuleUpdate

	for i := 1; ; i++ {
		prefix := fmt.Sprintf("SecurityGroupRule.%d.", i)

		ruleID := vals.Get(prefix + "SecurityGroupRuleId")
		if ruleID == "" {
			break
		}

		fromPort := 0
		parseIntValue(vals.Get(prefix+"SecurityGroupRule.FromPort"), &fromPort)
		toPort := 0
		parseIntValue(vals.Get(prefix+"SecurityGroupRule.ToPort"), &toPort)

		updates = append(updates, SecurityGroupRuleUpdate{
			SecurityGroupRuleID: ruleID,
			Protocol:            vals.Get(prefix + "SecurityGroupRule.IpProtocol"),
			CIDRIPv4:            vals.Get(prefix + "SecurityGroupRule.CidrIpv4"),
			CIDRIPv6:            vals.Get(prefix + "SecurityGroupRule.CidrIpv6"),
			PrefixListID:        vals.Get(prefix + "SecurityGroupRule.PrefixListId"),
			ReferencedGroupID:   vals.Get(prefix + "SecurityGroupRule.ReferencedGroupId"),
			Description:         vals.Get(prefix + "SecurityGroupRule.Description"),
			FromPort:            fromPort,
			ToPort:              toPort,
		})
	}

	if err := h.Backend.ModifySecurityGroupRules(groupID, updates); err != nil {
		return nil, err
	}

	return &genericReturnResponse{
		Xmlns:     ec2XMLNS,
		RequestID: reqID,
		Return:    ec2BooleanTrue,
	}, nil
}

// ---- Launch template handlers ----

type describeSecurityGroupRulesResponse struct {
	XMLName   xml.Name        `xml:"DescribeSecurityGroupRulesResponse"`
	Xmlns     string          `xml:"xmlns,attr"`
	RequestID string          `xml:"requestId"`
	NextToken string          `xml:"nextToken,omitempty"`
	Rules     sgRuleDetailSet `xml:"securityGroupRuleSet"`
}

type launchTemplateVersionSet struct {
	Items []launchTemplateVersionItem `xml:"item"`
}

type validateSecurityGroupQuotasForInterfaceResponse struct {
	XMLName   xml.Name `xml:"ValidateSecurityGroupQuotasForInterfaceResponse"`
	Xmlns     string   `xml:"xmlns,attr"`
	RequestID string   `xml:"requestId"`
	Valid     bool     `xml:"valid"`
}

func (h *Handler) handleValidateSecurityGroupQuotasForInterface(vals url.Values, reqID string) (any, error) {
	groupIDs := parseMemberList(vals, "SecurityGroupId")

	if err := h.Backend.ValidateSecurityGroupQuotasForInterface(groupIDs); err != nil {
		return nil, err
	}

	return &validateSecurityGroupQuotasForInterfaceResponse{
		Xmlns: ec2XMLNS, RequestID: reqID, Valid: true,
	}, nil
}

// registerSecurityGroupsOps registers the SecurityGroups operation handlers.
func registerSecurityGroupsOps(h *Handler, ops map[string]ec2ActionFn) {
	ops["ValidateSecurityGroupQuotasForInterface"] = h.handleValidateSecurityGroupQuotasForInterface
	ops["AssociateSecurityGroupVpc"] = h.handleAssociateSecurityGroupVpc
	ops["DisassociateSecurityGroupVpc"] = h.handleDisassociateSecurityGroupVpc
	ops["DescribeSecurityGroupReferences"] = h.handleDescribeSecurityGroupReferences
	ops["DescribeStaleSecurityGroups"] = h.handleDescribeStaleSecurityGroups
	ops["DescribeSecurityGroupVpcAssociations"] = h.handleDescribeSecurityGroupVpcAssociations
	ops["GetSecurityGroupsForVpc"] = h.handleGetSecurityGroupsForVpc
	ops["UpdateSecurityGroupRuleDescriptionsIngress"] = h.handleUpdateSGRuleDescriptionsIngress
	ops["UpdateSecurityGroupRuleDescriptionsEgress"] = h.handleUpdateSGRuleDescriptionsEgress
	ops["DescribeSecurityGroupRules"] = h.handleDescribeSecurityGroupRules
	ops["ModifySecurityGroupRules"] = h.handleModifySecurityGroupRules
}

// securityGroupsSupportedOperations lists the operation names registered by
// registerSecurityGroupsOps, for GetSupportedOperations().
func securityGroupsSupportedOperations() []string {
	return []string{
		"ValidateSecurityGroupQuotasForInterface",
		"AssociateSecurityGroupVpc",
		"DisassociateSecurityGroupVpc",
		"DescribeSecurityGroupReferences",
		"DescribeStaleSecurityGroups",
		"DescribeSecurityGroupVpcAssociations",
		"GetSecurityGroupsForVpc",
		"UpdateSecurityGroupRuleDescriptionsIngress",
		"UpdateSecurityGroupRuleDescriptionsEgress",
		"DescribeSecurityGroupRules",
		"ModifySecurityGroupRules",
	}
}

type authorizeSecurityGroupIngressResponse struct {
	XMLName              xml.Name        `xml:"AuthorizeSecurityGroupIngressResponse"`
	Xmlns                string          `xml:"xmlns,attr"`
	RequestID            string          `xml:"requestId"`
	SecurityGroupRuleSet sgRuleDetailSet `xml:"securityGroupRuleSet"`
	Return               bool            `xml:"return"`
}

type authorizeSecurityGroupEgressResponse struct {
	XMLName              xml.Name        `xml:"AuthorizeSecurityGroupEgressResponse"`
	Xmlns                string          `xml:"xmlns,attr"`
	RequestID            string          `xml:"requestId"`
	SecurityGroupRuleSet sgRuleDetailSet `xml:"securityGroupRuleSet"`
	Return               bool            `xml:"return"`
}

type revokeSecurityGroupIngressResponse struct {
	XMLName                     xml.Name           `xml:"RevokeSecurityGroupIngressResponse"`
	Xmlns                       string             `xml:"xmlns,attr"`
	RequestID                   string             `xml:"requestId"`
	RevokedSecurityGroupRuleSet sgRuleDetailSet    `xml:"revokedSecurityGroupRuleSet"`
	UnknownIPPermissionSet      []ipPermissionItem `xml:"unknownIpPermissionSet>item,omitempty"`
	Return                      bool               `xml:"return"`
}

func parseIPPermissions(vals url.Values) []SecurityGroupRule {
	var rules []SecurityGroupRule

	for i := 1; ; i++ {
		proto := vals.Get(fmt.Sprintf("IpPermissions.%d.IpProtocol", i))
		if proto == "" {
			break
		}

		base := SecurityGroupRule{Protocol: proto}
		// Ports default to 0 if not provided or unparseable, which is correct for protocols
		// like -1 (all traffic) where port ranges are not meaningful.
		_, _ = fmt.Sscan(vals.Get(fmt.Sprintf("IpPermissions.%d.FromPort", i)), &base.FromPort)
		_, _ = fmt.Sscan(vals.Get(fmt.Sprintf("IpPermissions.%d.ToPort", i)), &base.ToPort)

		prefix := fmt.Sprintf("IpPermissions.%d.", i)

		rules = appendPermissionTargets(rules, vals, prefix+"IpRanges", "CidrIp", base,
			func(r *SecurityGroupRule, v string) { r.IPRange = v })
		rules = appendPermissionTargets(rules, vals, prefix+"Ipv6Ranges", "CidrIpv6", base,
			func(r *SecurityGroupRule, v string) { r.IPv6Range = v })
		rules = appendPermissionTargets(rules, vals, prefix+"PrefixListIds", "PrefixListId", base,
			func(r *SecurityGroupRule, v string) { r.PrefixListID = v })
		rules = appendPermissionTargets(rules, vals, prefix+"Groups", "GroupId", base,
			func(r *SecurityGroupRule, v string) { r.SourceGroupID = v })
	}

	return rules
}

// appendPermissionTargets appends one rule per "<listPrefix>.N.<field>" entry, copying base and
// letting set record the entry's value.
func appendPermissionTargets(
	rules []SecurityGroupRule, vals url.Values, listPrefix, field string,
	base SecurityGroupRule, set func(*SecurityGroupRule, string),
) []SecurityGroupRule {
	for j := 1; ; j++ {
		v := vals.Get(fmt.Sprintf("%s.%d.%s", listPrefix, j, field))
		if v == "" {
			return rules
		}

		r := base
		r.Description = vals.Get(fmt.Sprintf("%s.%d.Description", listPrefix, j))
		set(&r, v)

		if r.SourceGroupID != "" {
			r.SourceGroupOwnerID = vals.Get(fmt.Sprintf("%s.%d.UserId", listPrefix, j))
		}

		rules = append(rules, r)
	}
}

func sgRuleDetailItemsFrom(details []*SecurityGroupRuleDetail) []sgRuleDetailItem {
	items := make([]sgRuleDetailItem, 0, len(details))
	for _, d := range details {
		items = append(items, sgRuleDetailItem{
			SecurityGroupRuleID: d.SecurityGroupRuleID,
			GroupID:             d.GroupID,
			Protocol:            d.Protocol,
			CIDRIPv4:            d.CIDRIPv4,
			CIDRIPv6:            d.CIDRIPv6,
			PrefixListID:        d.PrefixListID,
			ReferencedGroupInfo: referencedGroupInfoFor(d),
			Description:         d.Description,
			FromPort:            d.FromPort,
			ToPort:              d.ToPort,
			IsEgress:            d.IsEgress,
			TagSet:              tagItemsFromMap(d.Tags),
		})
	}

	return items
}

// applySecurityGroupRuleFilters applies the DescribeSecurityGroupRules filters
// (group-id, security-group-rule-id, tag-key, tag:<key>) to rules.
func applySecurityGroupRuleFilters(
	rules []*SecurityGroupRuleDetail,
	filters map[string][]string,
) []*SecurityGroupRuleDetail {
	return applyFilterList(rules, filters, func(d *SecurityGroupRuleDetail, name string, values []string) bool {
		switch name {
		case filterKeyGroupID:
			return anyEqual(d.GroupID, values)
		case "security-group-rule-id":
			return anyEqual(d.SecurityGroupRuleID, values)
		case filterKeyTagKey:
			for k := range d.Tags {
				if anyEqual(k, values) {
					return true
				}
			}

			return false
		}

		if tagKey, ok := strings.CutPrefix(name, "tag:"); ok {
			v, has := d.Tags[tagKey]

			return has && anyEqual(v, values)
		}

		return true
	})
}

// resolveSecurityGroupID returns the GroupId parameter, or resolves
// GroupName to an ID the same way handleDescribeSecurityGroups already
// does. AuthorizeSecurityGroupIngress, RevokeSecurityGroupIngress,
// DeleteSecurityGroup and UpdateSecurityGroupRuleDescriptions{Ingress,Egress}
// all declare GroupName as an alternative identifier for default-VPC
// groups (ec2@v1.319.1 doc comments), unlike their Egress-authorize/revoke
// siblings which only ever declare GroupId.
func (h *Handler) resolveSecurityGroupID(vals url.Values) (string, error) {
	if id := vals.Get("GroupId"); id != "" {
		return id, nil
	}

	name := vals.Get("GroupName")
	if name == "" {
		return "", fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}

	return h.resolveSecurityGroupIDByName(name)
}

func (h *Handler) resolveSecurityGroupIDByName(name string) (string, error) {
	for _, sg := range h.Backend.DescribeSecurityGroups(nil) {
		if sg.Name == name {
			return sg.ID, nil
		}
	}

	return "", fmt.Errorf("%w: %s", ErrSecurityGroupNotFound, name)
}

// sourceGroupNameRule builds the classic single-rule "authorize/revoke by
// source group name" form: AuthorizeSecurityGroupIngress and
// RevokeSecurityGroupIngress both declare a top-level SourceSecurityGroupName
// as an alternative to IpPermissions, documented to grant "full ICMP, UDP,
// and TCP access" (ec2@v1.319.1 api_op_AuthorizeSecurityGroupIngress.go) --
// unlike their Egress siblings, which declare the same field but mark it
// "Not supported. Use IP permissions instead." Returns ok=false when the
// field wasn't supplied.
func (h *Handler) sourceGroupNameRule(vals url.Values) (SecurityGroupRule, bool, error) {
	name := vals.Get("SourceSecurityGroupName")
	if name == "" {
		return SecurityGroupRule{}, false, nil
	}

	srcID, err := h.resolveSecurityGroupIDByName(name)
	if err != nil {
		return SecurityGroupRule{}, false, err
	}

	return SecurityGroupRule{Protocol: "-1", SourceGroupID: srcID}, true, nil
}

// ruleTagSpecification parses and validates the security-group-rule TagSpecifications.
func ruleTagSpecification(vals url.Values) (map[string]string, error) {
	tags := parseTagSpecification(vals, "security-group-rule")
	if err := validateTags(tags); err != nil {
		return nil, err
	}

	return tags, nil
}

func (h *Handler) handleAuthorizeSecurityGroupIngress(vals url.Values, reqID string) (any, error) {
	groupID, err := h.resolveSecurityGroupID(vals)
	if err != nil {
		return nil, err
	}

	rules := parseIPPermissions(vals)
	if len(rules) == 0 {
		if rule, ok, srcErr := h.sourceGroupNameRule(vals); srcErr != nil {
			return nil, srcErr
		} else if ok {
			rules = []SecurityGroupRule{rule}
		}
	}

	if len(rules) == 0 {
		return nil, fmt.Errorf("%w: the request must contain the parameter IpPermissions", ErrMissingParameter)
	}

	tags, err := ruleTagSpecification(vals)
	if err != nil {
		return nil, err
	}

	added, err := h.Backend.AuthorizeSecurityGroupRules(groupID, false, rules, tags)
	if err != nil {
		return nil, err
	}

	return &authorizeSecurityGroupIngressResponse{
		Xmlns:                ec2XMLNS,
		RequestID:            reqID,
		Return:               true,
		SecurityGroupRuleSet: sgRuleDetailSet{Items: sgRuleDetailItemsFrom(added)},
	}, nil
}

func (h *Handler) handleAuthorizeSecurityGroupEgress(vals url.Values, reqID string) (any, error) {
	groupID := vals.Get("GroupId")
	if groupID == "" {
		return nil, fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}

	rules := parseIPPermissions(vals)
	if len(rules) == 0 {
		return nil, fmt.Errorf("%w: the request must contain the parameter IpPermissions", ErrMissingParameter)
	}

	tags, err := ruleTagSpecification(vals)
	if err != nil {
		return nil, err
	}

	added, err := h.Backend.AuthorizeSecurityGroupRules(groupID, true, rules, tags)
	if err != nil {
		return nil, err
	}

	return &authorizeSecurityGroupEgressResponse{
		Xmlns:                ec2XMLNS,
		RequestID:            reqID,
		Return:               true,
		SecurityGroupRuleSet: sgRuleDetailSet{Items: sgRuleDetailItemsFrom(added)},
	}, nil
}

func (h *Handler) handleRevokeSecurityGroupIngress(vals url.Values, reqID string) (any, error) {
	groupID, err := h.resolveSecurityGroupID(vals)
	if err != nil {
		return nil, err
	}

	if ruleIDs := parseMemberList(vals, "SecurityGroupRuleId"); len(ruleIDs) > 0 {
		revoked, revokeErr := h.Backend.RevokeSecurityGroupRulesByID(groupID, false, ruleIDs)
		if revokeErr != nil {
			return nil, revokeErr
		}

		return &revokeSecurityGroupIngressResponse{
			Xmlns:                       ec2XMLNS,
			RequestID:                   reqID,
			Return:                      true,
			RevokedSecurityGroupRuleSet: sgRuleDetailSet{Items: sgRuleDetailItemsFrom(revoked)},
		}, nil
	}

	rules := parseIPPermissions(vals)
	if len(rules) == 0 {
		if rule, ok, srcErr := h.sourceGroupNameRule(vals); srcErr != nil {
			return nil, srcErr
		} else if ok {
			rules = []SecurityGroupRule{rule}
		}
	}

	revoked, unknown, err := h.Backend.RevokeSecurityGroupIngress(groupID, rules)
	if err != nil {
		return nil, err
	}

	return &revokeSecurityGroupIngressResponse{
		Xmlns:                       ec2XMLNS,
		RequestID:                   reqID,
		Return:                      true,
		RevokedSecurityGroupRuleSet: sgRuleDetailSet{Items: sgRuleDetailItemsFrom(revoked)},
		UnknownIPPermissionSet:      toIPPermissionItems(unknown),
	}, nil
}

// handleImportKeyPair is a stub for ImportKeyPair (accepts public key material, stores fingerprint).

func (h *Handler) handleDescribeSecurityGroups(vals url.Values, reqID string) (any, error) {
	ids := parseMemberList(vals, "GroupId")

	var groups []*SecurityGroup
	if names := parseMemberList(vals, "GroupName"); len(ids) == 0 && len(names) > 0 {
		for _, sg := range h.Backend.DescribeSecurityGroups(nil) {
			if anyEqual(sg.Name, names) {
				groups = append(groups, sg)
			}
		}

		if err := requireAllIDsPresent(
			names, groups, func(sg *SecurityGroup) string { return sg.Name }, ErrSecurityGroupNotFound,
		); err != nil {
			return nil, err
		}
	} else {
		groups = h.Backend.DescribeSecurityGroups(ids)

		if err := requireAllIDsPresent(
			ids, groups, func(sg *SecurityGroup) string { return sg.ID }, ErrSecurityGroupNotFound,
		); err != nil {
			return nil, err
		}
	}

	// Apply named filters: vpc-id, group-name, group-id.
	filters := parseEC2Filters(vals)
	groups = applySecurityGroupFilters(groups, filters, h.Backend)

	maxResults, offset, err := parseEC2Pagination(
		vals, ec2PageMinSecurityGroups, ec2PageMaxDefault, ec2PageMaxDefault,
	)
	if err != nil {
		return nil, err
	}

	var nextToken string
	groups, nextToken = pageSlice(groups, offset, maxResults)

	items := make([]sgItem, 0, len(groups))
	for _, sg := range groups {
		items = append(items, toSGItem(sg, h.Backend.TagsForResource(sg.ID)))
	}

	return &describeSecurityGroupsResponse{
		Xmlns:             ec2XMLNS,
		RequestID:         reqID,
		NextToken:         nextToken,
		SecurityGroupInfo: sgItemSet{Items: items},
	}, nil
}

func (h *Handler) handleCreateSecurityGroup(vals url.Values, reqID string) (any, error) {
	name := vals.Get("GroupName")
	desc := vals.Get("GroupDescription")
	vpcID := vals.Get("VpcId")

	if err := validateSecurityGroupText(name, desc); err != nil {
		return nil, err
	}

	sg, err := h.Backend.CreateSecurityGroupWithID(
		tagspkg.PinnedIDFromTagSpecs(vals, "security-group"), name, desc, vpcID,
	)
	if err != nil {
		return nil, err
	}

	tags := parseTagSpecification(vals, "security-group")
	if len(tags) > 0 {
		if err = h.Backend.CreateTags([]string{sg.ID}, tags); err != nil {
			return nil, err
		}
	}

	return &createSecurityGroupResponse{
		Xmlns:            ec2XMLNS,
		RequestID:        reqID,
		GroupID:          sg.ID,
		SecurityGroupArn: sg.ARN,
		Return:           true,
		TagSet:           tagItemsFromMap(tags),
	}, nil
}

func (h *Handler) handleDeleteSecurityGroup(vals url.Values, reqID string) (any, error) {
	id, err := h.resolveSecurityGroupID(vals)
	if err != nil {
		return nil, err
	}

	if err = h.Backend.DeleteSecurityGroup(id); err != nil {
		return nil, err
	}

	return &deleteSecurityGroupResponse{
		Xmlns:     ec2XMLNS,
		RequestID: reqID,
		GroupID:   id,
		Return:    true,
	}, nil
}

// handleRevokeSecurityGroupEgress removes matching egress rules from a security group.
// Terraform calls this to revoke the default egress rule when creating a security group.
func (h *Handler) handleRevokeSecurityGroupEgress(vals url.Values, reqID string) (any, error) {
	groupID := vals.Get("GroupId")
	if groupID == "" {
		return nil, fmt.Errorf("%w: GroupId is required", ErrInvalidParameter)
	}

	var (
		revoked []*SecurityGroupRuleDetail
		err     error
	)

	if ruleIDs := parseMemberList(vals, "SecurityGroupRuleId"); len(ruleIDs) > 0 {
		revoked, err = h.Backend.RevokeSecurityGroupRulesByID(groupID, true, ruleIDs)
	} else {
		revoked, err = h.Backend.RevokeSecurityGroupEgress(groupID, parseIPPermissions(vals))
	}

	if err != nil {
		return nil, err
	}

	return &revokeSecurityGroupEgressResponse{
		Xmlns:                       ec2XMLNS,
		RequestID:                   reqID,
		Return:                      true,
		RevokedSecurityGroupRuleSet: sgRuleDetailSet{Items: sgRuleDetailItemsFrom(revoked)},
	}, nil
}

func toSGItem(sg *SecurityGroup, tags map[string]string) sgItem {
	return sgItem{
		GroupID:             sg.ID,
		GroupName:           sg.Name,
		GroupDescription:    sg.Description,
		VPCID:               sg.VPCID,
		TagSet:              tagItemsFromMap(tags),
		IPPermissions:       toIPPermissionItems(sg.IngressRules),
		IPPermissionsEgress: toIPPermissionItems(sg.EgressRules),
	}
}

// toIPPermissionItems converts the flat per-range/per-source
// SecurityGroupRule entries this backend stores into one ipPermissionItem
// each, carrying a single IpRanges or Groups member. AWS's real wire shape
// allows either representation (fewer IpPermission entries each holding
// several ranges, or one per range); a typed client iterating the flattened
// result observes the same protocol/port/CIDR/group data either way.
func toIPPermissionItems(rules []SecurityGroupRule) []ipPermissionItem {
	items := make([]ipPermissionItem, 0, len(rules))

	for _, r := range rules {
		item := ipPermissionItem{
			IPProtocol: r.Protocol,
			FromPort:   r.FromPort,
			ToPort:     r.ToPort,
		}

		switch {
		case r.SourceGroupID != "":
			item.Groups = []userIDGroupPairItem{{
				GroupID:     r.SourceGroupID,
				UserID:      r.SourceGroupOwnerID,
				Description: r.Description,
			}}
		case r.IPRange != "":
			item.IPRanges = []ipRangeItem{{
				CidrIP:      r.IPRange,
				Description: r.Description,
			}}
		case r.IPv6Range != "":
			item.IPv6Ranges = []ipv6RangeItem{{
				CidrIPv6:    r.IPv6Range,
				Description: r.Description,
			}}
		case r.PrefixListID != "":
			item.PrefixListIDs = []prefixListIDItem{{
				PrefixListID: r.PrefixListID,
				Description:  r.Description,
			}}
		}

		items = append(items, item)
	}

	return items
}

type ipRangeItem struct {
	CidrIP      string `xml:"cidrIp"`
	Description string `xml:"description,omitempty"`
}

type userIDGroupPairItem struct {
	GroupID     string `xml:"groupId"`
	UserID      string `xml:"userId,omitempty"`
	Description string `xml:"description,omitempty"`
}

type ipv6RangeItem struct {
	CidrIPv6    string `xml:"cidrIpv6"`
	Description string `xml:"description,omitempty"`
}

type prefixListIDItem struct {
	PrefixListID string `xml:"prefixListId"`
	Description  string `xml:"description,omitempty"`
}

type ipPermissionItem struct {
	IPProtocol    string                `xml:"ipProtocol"`
	IPRanges      []ipRangeItem         `xml:"ipRanges>item,omitempty"`
	IPv6Ranges    []ipv6RangeItem       `xml:"ipv6Ranges>item,omitempty"`
	PrefixListIDs []prefixListIDItem    `xml:"prefixListIds>item,omitempty"`
	Groups        []userIDGroupPairItem `xml:"groups>item,omitempty"`
	FromPort      int                   `xml:"fromPort"`
	ToPort        int                   `xml:"toPort"`
}

type sgItem struct {
	GroupID             string             `xml:"groupId"`
	GroupName           string             `xml:"groupName"`
	GroupDescription    string             `xml:"groupDescription"`
	VPCID               string             `xml:"vpcId,omitempty"`
	TagSet              []simpleTagItem    `xml:"tagSet>item"`
	IPPermissions       []ipPermissionItem `xml:"ipPermissions>item"`
	IPPermissionsEgress []ipPermissionItem `xml:"ipPermissionsEgress>item"`
}

type sgItemSet struct {
	Items []sgItem `xml:"item"`
}

type describeSecurityGroupsResponse struct {
	XMLName           xml.Name  `xml:"DescribeSecurityGroupsResponse"`
	Xmlns             string    `xml:"xmlns,attr"`
	RequestID         string    `xml:"requestId"`
	NextToken         string    `xml:"nextToken,omitempty"`
	SecurityGroupInfo sgItemSet `xml:"securityGroupInfo"`
}

type createSecurityGroupResponse struct {
	XMLName          xml.Name        `xml:"CreateSecurityGroupResponse"`
	Xmlns            string          `xml:"xmlns,attr"`
	RequestID        string          `xml:"requestId"`
	GroupID          string          `xml:"groupId"`
	SecurityGroupArn string          `xml:"securityGroupArn"`
	TagSet           []simpleTagItem `xml:"tagSet>item"`
	Return           bool            `xml:"return"`
}

type deleteSecurityGroupResponse struct {
	XMLName   xml.Name `xml:"DeleteSecurityGroupResponse"`
	Xmlns     string   `xml:"xmlns,attr"`
	RequestID string   `xml:"requestId"`
	GroupID   string   `xml:"groupId"`
	Return    bool     `xml:"return"`
}

// revokeSecurityGroupEgressResponse matches RevokeSecurityGroupEgressOutput
// (ec2@v1.319.1 deserializers.go,
// awsEc2query_deserializeOpDocumentRevokeSecurityGroupEgressOutput): same
// shape as RevokeSecurityGroupIngressOutput. UnknownIpPermissionSet is always
// empty here since Backend.RevokeSecurityGroupEgress fails the whole call
// atomically on any unmatched rule rather than reporting it back as unknown.
type revokeSecurityGroupEgressResponse struct {
	XMLName                     xml.Name           `xml:"RevokeSecurityGroupEgressResponse"`
	Xmlns                       string             `xml:"xmlns,attr"`
	RequestID                   string             `xml:"requestId"`
	RevokedSecurityGroupRuleSet sgRuleDetailSet    `xml:"revokedSecurityGroupRuleSet"`
	UnknownIPPermissionSet      []ipPermissionItem `xml:"unknownIpPermissionSet>item,omitempty"`
	Return                      bool               `xml:"return"`
}

func referencedGroupInfoFor(d *SecurityGroupRuleDetail) *referencedGroupInfoItem {
	if d.ReferencedGroupID == "" {
		return nil
	}

	return &referencedGroupInfoItem{GroupID: d.ReferencedGroupID, UserID: d.ReferencedGroupUser}
}
