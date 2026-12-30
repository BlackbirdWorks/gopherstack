package cognitoidp

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

const (
	tokenTypeAccess  = "ACCESS_TOKEN"
	tokenTypeID      = "ID_TOKEN"
	tokenTypeSAML2   = "SAML2"
	oauthTokenBearer = "Bearer"
)

// DerivedTokenRequest is the input of a token exchange.
type DerivedTokenRequest struct {
	ClientID         string
	ClientSecret     string
	SubjectToken     string
	SubjectTokenType string
	ActorToken       string
	ActorTokenType   string
	RequestedType    string
	SubjectProvider  string
	ActorProvider    string
	Audiences        []string
	Resources        []string
	Scopes           []string
}

// DerivedToken is the result of a token exchange.
type DerivedToken struct {
	Token     string
	TokenType string
	Scopes    []string
	ExpiresIn int32
}

func validateDerivedRequest(req *DerivedTokenRequest) error {
	if len(req.Audiences) > 0 && len(req.Resources) > 0 {
		return fmt.Errorf("%w: you can't request both Audiences and Resources", ErrInvalidParameter)
	}

	if !slices.Contains([]string{tokenTypeAccess, tokenTypeID, tokenTypeSAML2}, req.SubjectTokenType) {
		return fmt.Errorf("%w: SubjectTokenType must be ACCESS_TOKEN, ID_TOKEN or SAML2", ErrInvalidParameter)
	}

	if req.RequestedType != "" && req.RequestedType != tokenTypeAccess && req.RequestedType != tokenTypeID {
		return fmt.Errorf("%w: RequestedTokenType must be ACCESS_TOKEN or ID_TOKEN", ErrInvalidParameter)
	}

	if req.ActorToken != "" && req.ActorTokenType == "" {
		return fmt.Errorf("%w: ActorTokenType is required with an ActorToken", ErrInvalidParameter)
	}

	if req.ActorTokenType != "" &&
		!slices.Contains([]string{tokenTypeAccess, tokenTypeID, tokenTypeSAML2}, req.ActorTokenType) {
		return fmt.Errorf("%w: ActorTokenType must be ACCESS_TOKEN, ID_TOKEN or SAML2", ErrInvalidParameter)
	}

	if err := validateExternalToken("Subject", req.SubjectTokenType, req.SubjectProvider); err != nil {
		return err
	}

	if req.ActorToken != "" {
		return validateExternalToken("Actor", req.ActorTokenType, req.ActorProvider)
	}

	return nil
}

func validateExternalToken(role, tokenType, provider string) error {
	switch {
	case tokenType == tokenTypeSAML2 && provider == "":
		return fmt.Errorf("%w: %sTokenProviderName is required for a SAML2 token", ErrInvalidParameter, role)
	case provider != "" && tokenType == tokenTypeAccess:
		return fmt.Errorf("%w: only an ID_TOKEN or SAML2 token can come from a third-party provider",
			ErrInvalidParameter)
	}

	return nil
}

func tokenUseFor(tokenType string) string {
	if tokenType == tokenTypeID {
		return tokenUseID
	}

	return tokenUseAccess
}

// GetDerivedToken exchanges a Cognito access or ID token for a new token of the same pool.
func (b *InMemoryBackend) GetDerivedToken(ctx context.Context, req *DerivedTokenRequest) (*DerivedToken, error) {
	if err := validateDerivedRequest(req); err != nil {
		return nil, err
	}

	ext, err := b.validateExternalTokens(ctx, req)
	if err != nil {
		return nil, err
	}

	b.mu.Lock("GetDerivedToken")

	params, issuer, scopes, err := b.derivedParamsLocked(req, ext)

	b.mu.Unlock()

	if err != nil {
		return nil, err
	}

	now := time.Now()
	idExpiry, accessExpiry := resolveTokenExpiries(params)

	if req.RequestedType == tokenTypeID {
		tok, sErr := issuer.signIDToken(params, now, idExpiry)

		return &DerivedToken{Token: tok, TokenType: tokenTypeID, ExpiresIn: int32(idExpiry.Seconds())}, sErr
	}

	tok, err := issuer.signAccessToken(params, now, accessExpiry, resolveScopeOrEmpty(scopes))
	if err != nil {
		return nil, err
	}

	return &DerivedToken{
		Token:     tok,
		TokenType: tokenTypeAccess,
		Scopes:    scopes,
		ExpiresIn: int32(accessExpiry.Seconds()),
	}, nil
}

func resolveScopeOrEmpty(scopes []string) string {
	if len(scopes) == 0 {
		return ""
	}

	return resolveAccessScope(scopes)
}

// derivedParamsLocked validates the exchange and builds the claims of the token to issue.
func (b *InMemoryBackend) derivedParamsLocked(
	req *DerivedTokenRequest, ext *externalTokens,
) (TokenParams, *tokenIssuer, []string, error) {
	client, err := b.checkClientSecretLocked(req.ClientID, req.ClientSecret, ErrNotAuthorized)
	if err != nil {
		return TokenParams{}, nil, nil, err
	}

	pool, ok := b.pools.Get(client.UserPoolID)
	if !ok {
		return TokenParams{}, nil, nil, fmt.Errorf("%w: pool %q not found", ErrUserPoolNotFound, client.UserPoolID)
	}

	subject, subjectClaims, err := b.exchangeSubject(pool, req, ext)
	if err != nil {
		return TokenParams{}, nil, nil, err
	}

	audiences, err := b.derivedAudiences(pool.ID, req)
	if err != nil {
		return TokenParams{}, nil, nil, err
	}

	params := b.derivedBaseParams(pool, client, subject)
	params.Audiences = audiences
	params.AuthSeq = b.derivedAuthSeqLocked(ext, subjectClaims)

	if ext.subject != nil {
		params.AuthTime = time.Now().Unix()
	}

	if req.ActorToken != "" {
		actor, aErr := b.exchangeActor(pool, req, ext)
		if aErr != nil {
			return TokenParams{}, nil, nil, aErr
		}

		params.Actor = actor
	}

	subjectScopes := tokenScopes(subjectClaims, req.SubjectTokenType)
	if ext.subject != nil {
		subjectScopes = intersectScopes(ext.subject.scopes, ext.subject.scopes, client.AllowedOAuthScopes)
	}

	scopes := intersectScopes(req.Scopes, subjectScopes, client.AllowedOAuthScopes)
	params.Scopes = scopes

	return params, pool.issuer, scopes, nil
}

// derivedAuthSeqLocked keeps a Cognito subject token's mint sequence so its revocation carries over; an external
// credential mints a fresh sequence.
func (b *InMemoryBackend) derivedAuthSeqLocked(ext *externalTokens, subjectClaims jwt.MapClaims) int64 {
	if ext.subject == nil {
		seq, _ := subjectClaims[claimAuthSeq].(float64)

		return int64(seq)
	}

	b.tokenSeq++

	return b.tokenSeq
}

func (b *InMemoryBackend) derivedBaseParams(pool *UserPool, client *UserPoolClient, user *User) TokenParams {
	settings := b.resolveClientTokenSettings(client.ClientID)

	return TokenParams{
		ClientID:          client.ClientID,
		Username:          user.Username,
		UserSub:           user.Sub,
		Groups:            b.userGroupsLocked(pool.ID, user.Username),
		AuthTime:          user.LastAuthTime.Unix(),
		Attributes:        user.Attributes,
		AccessTokenExpiry: settings.accessTokenExpiry,
		IDTokenExpiry:     settings.idTokenExpiry,
	}
}

func (b *InMemoryBackend) exchangeSubject(
	pool *UserPool, req *DerivedTokenRequest, ext *externalTokens,
) (*User, jwt.MapClaims, error) {
	if ext.subject != nil {
		user := b.linkedUserLocked(pool.ID, ext.subject.provider, ext.subject.subject)
		if user == nil {
			return nil, nil, fmt.Errorf("%w: the subject token is invalid or expired", ErrNotAuthorized)
		}

		if !user.Enabled {
			return nil, nil, fmt.Errorf("%w: user %q account is disabled", ErrNotAuthorized, user.Username)
		}

		return user, nil, nil
	}

	claims, err := pool.issuer.parseToken(req.SubjectToken, tokenUseFor(req.SubjectTokenType))
	if err != nil {
		return nil, nil, fmt.Errorf("%w: the subject token is invalid or expired", ErrNotAuthorized)
	}

	user, ok := b.userForClaims(pool, claims)
	if !ok {
		return nil, nil, fmt.Errorf("%w: the subject token is invalid or expired", ErrNotAuthorized)
	}

	return user, claims, nil
}

func (b *InMemoryBackend) exchangeActor(
	pool *UserPool, req *DerivedTokenRequest, ext *externalTokens,
) (map[string]any, error) {
	if ext.actor != nil {
		return map[string]any{claimSub: ext.actor.subject, claimIss: ext.actor.issuer}, nil
	}

	claims, err := pool.issuer.parseToken(req.ActorToken, tokenUseFor(req.ActorTokenType))
	if err != nil {
		return nil, fmt.Errorf("%w: the actor token is invalid or expired", ErrNotAuthorized)
	}

	if _, ok := b.userForClaims(pool, claims); !ok {
		return nil, fmt.Errorf("%w: the actor token is invalid or expired", ErrNotAuthorized)
	}

	sub, _ := claims[claimSub].(string)

	return map[string]any{claimSub: sub, claimIss: pool.issuer.issuerURL}, nil
}

func (b *InMemoryBackend) derivedAudiences(poolID string, req *DerivedTokenRequest) ([]string, error) {
	for _, id := range req.Resources {
		if _, ok := b.resourceServers.Get(resourceServerKey(poolID, id)); !ok {
			return nil, fmt.Errorf("%w: resource server %q not found in pool %q", ErrUserPoolNotFound, id, poolID)
		}
	}

	return slices.Concat(req.Audiences, req.Resources), nil
}

func tokenScopes(claims jwt.MapClaims, tokenType string) []string {
	if tokenType != tokenTypeAccess {
		return nil
	}

	s, _ := claims[claimScope].(string)

	return splitScopeString(s)
}

func splitScopeString(s string) []string {
	return strings.Fields(s)
}

// intersectScopes is requested ∩ subject ∩ allowed; with no request the subject's scopes carry over.
func intersectScopes(requested, subject, allowed []string) []string {
	if len(requested) == 0 {
		return slices.Clone(subject)
	}

	out := make([]string, 0, len(requested))

	for _, s := range requested {
		if slices.Contains(subject, s) && slices.Contains(allowed, s) {
			out = append(out, s)
		}
	}

	slices.Sort(out)

	return slices.Compact(out)
}

type derivedTokenInput struct {
	ClientID                 string   `json:"ClientId"`
	ClientSecret             string   `json:"ClientSecret,omitempty"`
	SubjectToken             string   `json:"SubjectToken"`
	SubjectTokenType         string   `json:"SubjectTokenType"`
	SubjectTokenProviderName string   `json:"SubjectTokenProviderName,omitempty"`
	ActorToken               string   `json:"ActorToken,omitempty"`
	ActorTokenType           string   `json:"ActorTokenType,omitempty"`
	ActorTokenProviderName   string   `json:"ActorTokenProviderName,omitempty"`
	RequestedTokenType       string   `json:"RequestedTokenType,omitempty"`
	Audiences                []string `json:"Audiences,omitempty"`
	Resources                []string `json:"Resources,omitempty"`
	Scopes                   []string `json:"Scopes,omitempty"`
}

type derivedTokenOutput struct {
	IssuedToken     string   `json:"IssuedToken"`
	IssuedTokenType string   `json:"IssuedTokenType"`
	TokenType       string   `json:"TokenType"`
	Scopes          []string `json:"Scopes,omitempty"`
	ExpiresIn       int32    `json:"ExpiresIn"`
}

func (h *Handler) handleGetDerivedToken(ctx context.Context, in *derivedTokenInput) (*derivedTokenOutput, error) {
	out, err := h.Backend.GetDerivedToken(ctx, &DerivedTokenRequest{
		ClientID: in.ClientID, ClientSecret: in.ClientSecret, SubjectToken: in.SubjectToken,
		SubjectTokenType: in.SubjectTokenType, ActorToken: in.ActorToken, ActorTokenType: in.ActorTokenType,
		RequestedType: in.RequestedTokenType, Audiences: in.Audiences, Resources: in.Resources, Scopes: in.Scopes,
		SubjectProvider: in.SubjectTokenProviderName, ActorProvider: in.ActorTokenProviderName,
	})
	if err != nil {
		return nil, err
	}

	return &derivedTokenOutput{
		IssuedToken: out.Token, IssuedTokenType: out.TokenType, TokenType: oauthTokenBearer,
		Scopes: out.Scopes, ExpiresIn: out.ExpiresIn,
	}, nil
}

func (h *Handler) derivedTokenOps() map[string]service.JSONOpFunc {
	return map[string]service.JSONOpFunc{"GetDerivedToken": service.WrapOp(h.handleGetDerivedToken)}
}
