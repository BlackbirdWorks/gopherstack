package cognitoidp

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"time"
)

// externalIdentity is a subject or actor proven by a token from a federated identity provider.
type externalIdentity struct {
	provider string
	subject  string
	issuer   string
	scopes   []string
}

type externalTokens struct {
	subject *externalIdentity
	actor   *externalIdentity
}

func (b *InMemoryBackend) derivedPoolID(clientID string) (string, error) {
	b.mu.RLock("DerivedPoolID")
	defer b.mu.RUnlock()

	c, ok := b.clients.Get(clientID)
	if !ok {
		return "", fmt.Errorf("%w: client %q not found", ErrClientNotFound, clientID)
	}

	return c.UserPoolID, nil
}

// validateExternalTokens checks third-party subject and actor tokens, which needs network I/O, before b.mu is taken.
func (b *InMemoryBackend) validateExternalTokens(
	ctx context.Context,
	req *DerivedTokenRequest,
) (*externalTokens, error) {
	ext := &externalTokens{}
	if req.SubjectProvider == "" && req.ActorProvider == "" {
		return ext, nil
	}

	poolID, err := b.derivedPoolID(req.ClientID)
	if err != nil {
		return nil, err
	}

	if req.SubjectProvider != "" {
		if ext.subject, err = b.externalIdentityFor(
			ctx, poolID, req.SubjectProvider, req.SubjectTokenType, req.SubjectToken,
		); err != nil {
			return nil, err
		}
	}

	if req.ActorProvider != "" && req.ActorToken != "" {
		if ext.actor, err = b.externalIdentityFor(
			ctx, poolID, req.ActorProvider, req.ActorTokenType, req.ActorToken,
		); err != nil {
			return nil, err
		}
	}

	return ext, nil
}

func (b *InMemoryBackend) externalIdentityFor(
	ctx context.Context, poolID, provider, tokenType, token string,
) (*externalIdentity, error) {
	idp, ok := b.federationProvider(poolID, provider, "")
	if !ok {
		return nil, fmt.Errorf("%w: identity provider %q not found in pool %q", ErrUserPoolNotFound, provider, poolID)
	}

	var (
		claims map[string]any
		issuer string
		err    error
	)

	switch {
	case tokenType == tokenTypeSAML2 && idp.ProviderType == providerTypeSAML:
		claims, issuer, err = verifySAMLSubjectToken(ctx, poolID, idp, token)
	case tokenType == tokenTypeID && oidcStyleProvider(idp.ProviderType):
		claims, issuer, err = verifyOIDCSubjectToken(ctx, idp, token)
	default:
		return nil, fmt.Errorf("%w: a %s token cannot come from a %s provider",
			ErrInvalidParameter, tokenType, idp.ProviderType)
	}

	if err != nil {
		return nil, fmt.Errorf("%w: the token from provider %q is invalid or expired", ErrNotAuthorized, provider)
	}

	subject := claimString(claims[idpSubjectClaim(idp)])
	if subject == "" {
		return nil, fmt.Errorf("%w: IdP claim %q is missing", ErrInvalidParameter, idpSubjectClaim(idp))
	}

	return &externalIdentity{
		provider: provider, subject: subject, issuer: issuer, scopes: externalScopes(claims),
	}, nil
}

// externalScopes reads the scopes an external token holds from its scope or scp claim.
func externalScopes(claims map[string]any) []string {
	if s, ok := claims[claimScope].(string); ok {
		return splitScopeString(s)
	}

	list, _ := claims["scp"].([]any)
	out := make([]string, 0, len(list))

	for _, v := range list {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}

	return out
}

func idpSubjectClaim(idp *IdentityProvider) string {
	if c := idp.AttributeMapping[attrUsernameMap]; c != "" {
		return c
	}

	return claimSub
}

func verifyOIDCSubjectToken(ctx context.Context, idp *IdentityProvider, token string) (map[string]any, string, error) {
	cfg, err := loadOIDCConfig(ctx, idp.ProviderType, idp.ProviderDetails)
	if err != nil {
		return nil, "", err
	}

	claims, err := cfg.verifyJWT(ctx, token)

	return claims, cfg.issuer, err
}

// verifySAMLSubjectToken validates a signed SAML 2.0 assertion, bare or inside a Response, against the provider's keys.
func verifySAMLSubjectToken(
	ctx context.Context, poolID string, idp *IdentityProvider, token string,
) (map[string]any, string, error) {
	md, err := loadSAMLMetadata(ctx, idp.ProviderDetails)
	if err != nil {
		return nil, "", err
	}

	res, err := validateSAMLToken(decodeSAMLToken(token), md, &samlExpect{poolID: poolID}, time.Now())
	if err != nil {
		return nil, "", err
	}

	return res.claims, md.entityID, nil
}

// decodeSAMLToken accepts the assertion as raw XML or as base64 (standard or URL alphabet).
func decodeSAMLToken(token string) []byte {
	trimmed := strings.TrimSpace(token)
	if strings.HasPrefix(trimmed, "<") {
		return []byte(trimmed)
	}

	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if raw, err := enc.DecodeString(trimmed); err == nil {
			return raw
		}
	}

	return nil
}
