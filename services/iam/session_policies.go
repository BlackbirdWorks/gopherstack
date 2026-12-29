package iam

import (
	"context"
	"slices"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
)

// managedPolicyLookup is an optional EnforcementBackend capability resolving session PolicyArns.
type managedPolicyLookup interface {
	ManagedPolicyDocument(policyArn string) (string, bool)
}

// applyCallerSessionPolicies is a no-op for principals without session policies.
func applyCallerSessionPolicies(
	ctx context.Context, backend EnforcementBackend, dec requestDecision,
	resourceDocs []string, action, resource string, condCtx ConditionContext,
) requestDecision {
	p := awsmeta.GetPrincipal(ctx)
	if p == nil || (len(p.SessionPolicies) == 0 && len(p.SessionPolicyArns) == 0) || !dec.allow {
		return dec
	}

	docs := p.SessionPolicies
	unresolved := false

	for _, arn := range p.SessionPolicyArns {
		doc, resolved := "", false
		if l, ok := backend.(managedPolicyLookup); ok {
			doc, resolved = l.ManagedPolicyDocument(arn)
		}

		if !resolved {
			unresolved = true

			continue
		}

		docs = append(slices.Clip(docs), doc)
	}

	if unresolved {
		if denied := denyOnSessionDeny(docs, dec, action, resource, condCtx); !denied.allow {
			return denied
		}

		return requestDecision{reason: reasonImplicitDeny}
	}

	if resourceNamesSession(resourceDocs, action, resource, condCtx) {
		return denyOnSessionDeny(docs, dec, action, resource, condCtx)
	}

	return applySessionPolicies(docs, dec, action, resource, condCtx)
}

// resourceNamesSession reports whether a resource policy allows the session by naming its ARN directly,
// which session policies do not limit.
func resourceNamesSession(resourceDocs []string, action, resource string, condCtx ConditionContext) bool {
	if condCtx.PrincipalARN == "" {
		return false
	}

	named := make([]string, 0, len(resourceDocs))

	for _, d := range resourceDocs {
		named = append(named, filterExactPrincipalDoc(d, condCtx.PrincipalARN))
	}

	return EvaluatePolicies(named, action, resource, condCtx) == EvalAllow
}

func filterExactPrincipalDoc(doc, principalArn string) string {
	return filterDocStatements(doc, func(m map[string]any) bool {
		p, ok := m["Principal"].(map[string]any)
		if !ok {
			return false
		}

		var list []any

		switch a := p["AWS"].(type) {
		case string:
			list = []any{a}
		case []any:
			list = a
		}

		for _, e := range list {
			if s, isStr := e.(string); isStr && strings.EqualFold(s, principalArn) {
				return true
			}
		}

		return false
	})
}

// denyOnSessionDeny keeps the direct-session grant except where a session policy explicitly denies.
func denyOnSessionDeny(
	docs []string, dec requestDecision, action, resource string, condCtx ConditionContext,
) requestDecision {
	for _, doc := range docs {
		if res, match := ExplainPolicies([]string{doc}, action, resource, condCtx); res == EvalExplicitDeny {
			return requestDecision{reason: reasonImplicitDeny, match: match, explicit: true}
		}
	}

	return dec
}

// applySessionPolicies denies an otherwise allowed request unless every session policy allows it;
// an explicit deny in any of them is final.
func applySessionPolicies(
	docs []string, dec requestDecision, action, resource string, condCtx ConditionContext,
) requestDecision {
	if !dec.allow {
		return dec
	}

	denied := false
	out := requestDecision{reason: reasonImplicitDeny}

	for _, doc := range docs {
		res, match := ExplainPolicies([]string{doc}, action, resource, condCtx)
		if res == EvalAllow {
			continue
		}

		if res == EvalExplicitDeny {
			return requestDecision{reason: reasonImplicitDeny, match: match, explicit: true}
		}

		if !denied {
			denied, out.match = true, match
		}
	}

	if denied {
		return out
	}

	return dec
}
