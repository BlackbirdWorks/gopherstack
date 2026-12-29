package iam

import (
	"context"
	"net/http"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

// KeyCaller identifies a caller that reached a service outside HTTP by access key.
type KeyCaller struct {
	AccessKeyID  string
	SessionToken string
	SourceIP     string
	Region       string
}

// KeyAuthorizer applies the HTTP enforcement rules (identity, boundary, SCP/RCP) to non-HTTP callers.
type KeyAuthorizer struct {
	Backend   EnforcementBackend
	Resolvers awsmeta.PrincipalResolverChain
	Config    EnforcementConfig
}

// Known reports whether the caller resolves to an identity enforcement can evaluate.
func (k *KeyAuthorizer) Known(ctx context.Context, c KeyCaller) bool {
	_, _, _, _, ok := k.resolve(ctx, c)

	return ok
}

// Allows reports whether the caller may perform action on resource, deciding exactly as the HTTP middleware:
// an unresolved caller passes unless unresolvedCallerAllowed says otherwise, and audit mode records but never denies.
func (k *KeyAuthorizer) Allows(ctx context.Context, c KeyCaller, action, resource string) bool {
	docs, boundary, condCtx, ctx, ok := k.resolve(ctx, c)
	if !ok {
		return k.unresolved(ctx, action)
	}

	var boundaryDocs []string
	if boundary != "" {
		boundaryDocs = []string{boundary}
	}

	match := arn.Canonical(resource)
	if match == "" {
		match = "*"
	}

	dec := decideScoped(docs, boundaryDocs, nil, action, match, condCtx, RequestScope{})
	dec = applyCallerSessionPolicies(ctx, k.Backend, dec, nil, action, match, condCtx)
	dec, scpMsg := k.Config.applyRCPs(ctx, dec, action, resource, match, condCtx)

	if scpMsg == "" {
		dec, _ = k.Config.applySCPs(dec, action, match, condCtx)
	}

	k.Config.recordWithID("", dec, action, match, condCtx.PrincipalARN, c.AccessKeyID)

	if dec.allow {
		return true
	}

	if k.Config.Audit {
		logger.Load(ctx).InfoContext(ctx, "IAM audit: request would be denied",
			"caller", c.AccessKeyID, "action", action, "resource", match, "reason", dec.reason)

		return true
	}

	return false
}

func (k *KeyAuthorizer) unresolved(ctx context.Context, action string) bool {
	if unresolvedCallerAllowed(ctx, k.Backend) {
		return true
	}

	k.Config.recordWithID("", requestDecision{reason: reasonUnresolvedCaller}, action, "*", "", "")

	return k.Config.Audit
}

func (k *KeyAuthorizer) resolve(
	ctx context.Context, c KeyCaller,
) ([]string, string, ConditionContext, context.Context, bool) {
	meta := *awsmeta.Get(ctx)
	meta.AccessKeyID = c.AccessKeyID
	meta.SecurityToken = c.SessionToken

	if c.Region != "" {
		meta.Region = c.Region
	}

	if id, ok := awsmeta.AccountFromAccessKey(c.AccessKeyID); ok {
		meta.Account = id
	}

	if p, ok := k.Resolvers.ResolvePrincipal(ctx, c.AccessKeyID, c.SessionToken); ok {
		meta.Principal = p

		if p.AccountID != "" {
			meta.Account = p.AccountID
		}
	}

	ctx = awsmeta.Set(ctx, &meta)

	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "/", http.NoBody)
	if err != nil {
		return nil, "", ConditionContext{}, ctx, false
	}

	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+c.AccessKeyID+"/20060102/us-east-1/dax/aws4_request")
	r.RemoteAddr = c.SourceIP

	docs, boundary, condCtx, _, ok := resolveCallerIdentityPolicies(ctx, r, k.Backend)

	return docs, boundary, condCtx, ctx, ok
}
