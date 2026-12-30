package cloudformation

import (
	"encoding/json/v2"
	"fmt"
	"slices"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/collections"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// Stack policy evaluation semantics below are transcribed from AWS's
// documentation, not the SDK: the policy body is an opaque string with no
// wire type in aws-sdk-go-v2, so there is no types/types.go line to cite.
// Source: https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/protect-stack-resources.html
//
// Implemented: Effect (Allow/Deny, Deny always overrides Allow), Action
// (Update:Modify / Update:Replace / Update:Delete / Update:*, with "*"
// wildcards), Resource (LogicalResourceId/<id>, with "*" wildcards), and
// Condition (StringEquals/StringLike on ResourceType). Once a policy is set,
// an update action on a resource is denied unless some statement explicitly
// allows it and no statement denies it -- quoting the doc: "After you set a
// stack policy, all of the resources in the stack are protected by default"
// and "When you set a stack policy on your stack, any update not explicitly
// allowed is denied by default." No policy set at all means no restriction
// ("When you create a stack, all update actions are allowed on all
// resources").
//
// NotAction and NotResource invert their positive counterparts. An Allow with NotResource grants the
// resource-type axis implicitly, and a default denial needs both axes denied, so its exclusions protect
// nothing (protect-stack-resources.html, "Avoid using NotResource to protect resources").
//
// Principal is required by AWS's syntax but only the wildcard "*" is a valid
// value, so it carries no information for a single-account emulator; it is
// accepted (parsed, ignored) but not evaluated.
type stackPolicyDocument struct {
	Statement []stackPolicyStatement `json:"Statement"`
}

type stackPolicyStatement struct {
	Condition *stackPolicyCondition `json:"Condition"`
	Effect    string                `json:"Effect"`
	Action    stackPolicyStringSet  `json:"Action"`
	Resource  stackPolicyStringSet  `json:"Resource"`

	NotAction   stackPolicyStringSet `json:"NotAction"`
	NotResource stackPolicyStringSet `json:"NotResource"`
}

type stackPolicyCondition struct {
	StringEquals map[string]stackPolicyStringSet `json:"StringEquals"`
	StringLike   map[string]stackPolicyStringSet `json:"StringLike"`
}

// stackPolicyStringSet unmarshals a JSON value that is either a single
// string or an array of strings, matching how stack policies write
// Action/Resource/Condition values (e.g. "Update:*" vs ["Update:Replace",
// "Update:Delete"]).
type stackPolicyStringSet []string

func (s *stackPolicyStringSet) UnmarshalJSON(data []byte) error {
	var single string
	if err := json.Unmarshal(data, &single, jsonx.V1()); err == nil {
		*s = stackPolicyStringSet{single}

		return nil
	}

	var multi []string
	if err := json.Unmarshal(data, &multi, jsonx.V1()); err != nil {
		return err
	}

	*s = multi

	return nil
}

const (
	stackPolicyEffectAllow = "Allow"
	stackPolicyEffectDeny  = "Deny"

	updateActionModify  = "Update:Modify"
	updateActionReplace = "Update:Replace"
	updateActionDelete  = "Update:Delete"

	stackPolicyResourcePrefix = "LogicalResourceId/"
)

// parseStackPolicyDocument parses a stack policy body. Returns an error for
// malformed JSON so a garbage policy is rejected at SetStackPolicy time
// rather than silently never enforcing anything at UpdateStack time.
func parseStackPolicyDocument(policy string) (*stackPolicyDocument, error) {
	var doc stackPolicyDocument
	if err := json.Unmarshal([]byte(policy), &doc, jsonx.V1()); err != nil {
		return nil, fmt.Errorf("malformed stack policy: %w", err)
	}

	return &doc, nil
}

// evaluateStackPolicy reports whether action is permitted against the
// resource identified by logicalID/resourceType under policy. An empty
// policy (none set) allows everything.
func evaluateStackPolicy(policy, logicalID, resourceType, action string) (bool, error) {
	if policy == "" {
		return true, nil
	}

	doc, err := parseStackPolicyDocument(policy)
	if err != nil {
		return false, err
	}

	resourceTarget := stackPolicyResourcePrefix + logicalID
	allowed := false

	for _, stmt := range doc.Statement {
		if !stmt.appliesTo(resourceTarget, resourceType, action) {
			continue
		}

		switch stmt.Effect {
		case stackPolicyEffectDeny:
			return false, nil
		case stackPolicyEffectAllow:
			allowed = true
		}
	}

	return allowed, nil
}

func (s stackPolicyStatement) appliesTo(resourceTarget, resourceType, action string) bool {
	if !matchesPositiveOrNot(s.Action, s.NotAction, action) {
		return false
	}
	allowsAnyResource := s.Effect == stackPolicyEffectAllow && len(s.NotResource) > 0
	if !allowsAnyResource && !matchesPositiveOrNot(s.Resource, s.NotResource, resourceTarget) {
		return false
	}
	if s.Condition != nil && !s.Condition.matchesResourceType(resourceType) {
		return false
	}

	return true
}

func (c stackPolicyCondition) matchesResourceType(resourceType string) bool {
	if slices.Contains(c.StringEquals["ResourceType"], resourceType) {
		return true
	}
	for _, v := range c.StringLike["ResourceType"] {
		if wildcardMatch(v, resourceType) {
			return true
		}
	}

	return false
}

func matchesPositiveOrNot(positive, negated stackPolicyStringSet, target string) bool {
	if len(negated) > 0 {
		return !matchesAny(negated, target)
	}

	return matchesAny(positive, target)
}

func matchesAny(patterns stackPolicyStringSet, target string) bool {
	for _, p := range patterns {
		if wildcardMatch(p, target) {
			return true
		}
	}

	return false
}

// wildcardMatch reports whether s matches pattern, where "*" matches any run
// of characters -- the only wildcard AWS documents for stack policy Action,
// Resource and Condition ResourceType values.
func wildcardMatch(pattern, s string) bool {
	if !strings.Contains(pattern, "*") {
		return pattern == s
	}

	parts := strings.Split(pattern, "*")
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	s = s[len(parts[0]):]

	for _, part := range parts[1 : len(parts)-1] {
		idx := strings.Index(s, part)
		if idx < 0 {
			return false
		}
		s = s[idx+len(part):]
	}

	return strings.HasSuffix(s, parts[len(parts)-1])
}

// stackPolicyActionForChange maps a computed resource change (from
// diffTemplates/computeChanges) to the stack policy Action it must be
// checked against. Only existing resources being modified or removed are
// gated -- AWS's stack policy model protects existing resources during
// updates; a brand-new resource has no prior state to protect, so Add
// changes are never checked (ok is false).
//
// A Conditional replacement is gated as Update:Modify: the update engine only replaces on an
// always-replacing property or a type change (see planResourceUpdate), so a conditional one runs in place.
func stackPolicyActionForChange(rc ResourceChange) (string, bool) {
	switch rc.Action {
	case "Remove":
		return updateActionDelete, true
	case changeActionModify:
		if rc.Replacement == replacementTrue {
			return updateActionReplace, true
		}

		return updateActionModify, true
	default:
		return "", false
	}
}

// stackPolicyDependentChanges lists resources that CloudFormation updates in place only because they
// reference a replaced resource; the stack policy gates them as Update:Modify. Resources with a false
// Condition and references in an unselected Fn::If branch do not count.
func stackPolicyDependentChanges(
	changes []Change, newTemplateBody string, params map[string]string,
) []ResourceChange {
	replaced := map[string]struct{}{}
	touched := map[string]struct{}{}

	for _, c := range changes {
		touched[c.ResourceChange.LogicalID] = struct{}{}

		if c.ResourceChange.Action == changeActionModify && c.ResourceChange.Replacement == replacementTrue {
			replaced[c.ResourceChange.LogicalID] = struct{}{}
		}
	}

	if len(replaced) == 0 {
		return nil
	}

	tmpl, err := ParseTemplate(newTemplateBody)
	if err != nil {
		return nil
	}

	conds := evaluateConditions(tmpl.Conditions, params, nil)
	pruneConditional(tmpl, params)

	var out []ResourceChange

	for _, id := range collections.SortedKeys(tmpl.Resources) {
		if _, done := touched[id]; done {
			continue
		}

		refs := map[string]struct{}{}
		scanResourceRefs(selectIfBranches(tmpl.Resources[id].Properties, conds), replaced, refs)

		if len(refs) > 0 {
			out = append(out, ResourceChange{
				Action: changeActionModify, LogicalID: id, ResourceType: tmpl.Resources[id].Type,
			})
		}
	}

	return out
}

// selectIfBranches replaces every Fn::If with the branch its condition selects.
func selectIfBranches(v any, conds map[string]bool) any {
	switch t := v.(type) {
	case map[string]any:
		if args, ok := t[fnIf].([]any); ok && len(args) == 3 {
			name, _ := args[0].(string)
			if conds[name] {
				return selectIfBranches(args[1], conds)
			}

			return selectIfBranches(args[2], conds)
		}

		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = selectIfBranches(e, conds)
		}

		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = selectIfBranches(e, conds)
		}

		return out
	}

	return v
}
