package cloudformation

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// ErrTypeNotShared is a DescribeType of another account's type that its policy does not grant to the caller.
var ErrTypeNotShared = errors.New("type is not shared with the caller")

const (
	condStringEquals   = "StringEquals"
	condOrgID          = "aws:PrincipalOrgID"
	condOrgPaths       = "aws:PrincipalOrgPaths"
	condForAnyEquals   = "ForAnyValue:StringEquals"
	condForAnyStrLike  = "ForAnyValue:StringLike"
	typePolicyDenyWord = "Deny"
)

type typeCallerIdentity struct {
	account string
	orgID   string
	orgPath string
}

// DescribeTypeAs is DescribeType for a caller: another account sees the type only when its policy grants it.
func (b *InMemoryBackend) DescribeTypeAs(caller, typeName, arn, versionID string) (*TypeDetails, error) {
	details, err := b.DescribeType(typeName, arn, versionID)
	if err != nil {
		return nil, err
	}

	b.mu.RLock("DescribeTypeAs")
	owner := b.accountID
	policy, hasPolicy := b.typePolicies[details.TypeArn]
	dir := b.orgDirectory
	b.mu.RUnlock()

	if caller == "" || caller == owner {
		return details, nil
	}

	if hasPolicy && typePolicyGrants(policy.PolicyDocument, resolveCaller(dir, caller)) {
		return details, nil
	}

	return nil, fmt.Errorf("%w: %s", ErrTypeNotShared, details.TypeArn)
}

func resolveCaller(dir OrganizationsDirectory, account string) typeCallerIdentity {
	id := typeCallerIdentity{account: account}
	if dir == nil {
		return id
	}

	p, err := dir.OrganizationPathForAccount(account)
	if err != nil {
		return id
	}

	id.orgPath = p
	id.orgID, _, _ = strings.Cut(p, "/")

	return id
}

// typePolicyGrants reports whether doc allows the caller: any matching Deny wins, then any matching Allow.
func typePolicyGrants(doc string, caller typeCallerIdentity) bool {
	var d typePolicyDoc
	if err := json.Unmarshal([]byte(doc), &d, jsonx.V1()); err != nil {
		return false
	}

	stmts, err := typePolicyStatements(d.Statement)
	if err != nil {
		return false
	}

	allowed := false

	for _, st := range stmts {
		if !statementMatchesCaller(st, caller) {
			continue
		}

		if st.Effect == typePolicyDenyWord {
			return false
		}

		allowed = true
	}

	return allowed
}

func statementMatchesCaller(st typePolicyStatement, caller typeCallerIdentity) bool {
	return principalMatches(st.Principal, caller.account) && conditionMatches(st.Condition, caller)
}

func principalMatches(principal any, account string) bool {
	if s, ok := principal.(string); ok {
		return s == "*"
	}

	m, ok := principal.(map[string]any)
	if !ok {
		return false
	}

	for _, id := range policyValues(m["AWS"]) {
		if id == account || strings.HasSuffix(id, ":iam::"+account+":root") {
			return true
		}
	}

	return false
}

func conditionMatches(cond map[string]any, caller typeCallerIdentity) bool {
	for op, raw := range cond {
		keys, _ := raw.(map[string]any)
		for key, vals := range keys {
			if !conditionKeyMatches(op, key, policyValues(vals), caller) {
				return false
			}
		}
	}

	return true
}

func conditionKeyMatches(op, key string, vals []string, caller typeCallerIdentity) bool {
	switch {
	case op == condStringEquals && key == condOrgID:
		return caller.orgID != "" && slices.Contains(vals, caller.orgID)
	case key == condOrgPaths && caller.orgPath != "" && op == condForAnyEquals:
		return slices.Contains(vals, caller.orgPath)
	case key == condOrgPaths && caller.orgPath != "" && op == condForAnyStrLike:
		return slices.ContainsFunc(vals, func(v string) bool { return wildcardMatch(v, caller.orgPath) })
	}

	return false
}

func policyValues(raw any) []string {
	switch v := raw.(type) {
	case string:
		return []string{v}
	case []any:
		out := make([]string, 0, len(v))

		for _, e := range v {
			if s, ok := e.(string); ok {
				out = append(out, s)
			}
		}

		return out
	}

	return nil
}
