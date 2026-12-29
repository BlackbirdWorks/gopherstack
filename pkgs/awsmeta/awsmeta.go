// Package awsmeta defines the Metadata struct that carries AWS request-scoped
// identity (account, region, partition, request ID) and a helper to populate
// it from an *http.Request.
//
// Storage on context.Context is delegated to pkgs/ctxval — this package
// exposes a single Key plus thin Set/Get/Region/Account wrappers so service
// backends pull metadata uniformly without each one defining its own key.
package awsmeta

import (
	"context"
	"net/http"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/ctxval"
	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
)

// PrincipalKind describes the type of AWS principal making a request.
type PrincipalKind string

const (
	// PrincipalKindUser represents an IAM user principal.
	PrincipalKindUser PrincipalKind = "User"
	// PrincipalKindAssumedRole represents an STS assumed-role session principal.
	PrincipalKindAssumedRole PrincipalKind = "AssumedRole"
	// PrincipalKindRole represents an IAM role principal.
	PrincipalKindRole PrincipalKind = "Role"
	// PrincipalKindRoot represents the AWS account root user principal.
	PrincipalKindRoot PrincipalKind = "Root"
	// PrincipalKindAnonymous represents an unauthenticated/anonymous caller.
	PrincipalKindAnonymous PrincipalKind = "Anonymous"
)

// Principal represents the resolved AWS identity of the caller.
type Principal struct {
	Kind           PrincipalKind `json:"kind"`
	Arn            string        `json:"arn"`
	UserName       string        `json:"userName,omitempty"`
	AccountID      string        `json:"accountID"`
	SessionName    string        `json:"sessionName,omitempty"`
	UserID         string        `json:"userID,omitempty"`
	SourceIdentity string        `json:"sourceIdentity,omitempty"`
	// SessionPolicies narrow the principal's permissions; every one must allow a request.
	SessionPolicies []string `json:"sessionPolicies,omitempty"`
	// SessionPolicyArns are managed policies passed as session policies; IAM resolves them at evaluation.
	SessionPolicyArns []string `json:"sessionPolicyArns,omitempty"`
}

// PrincipalResolver resolves an access key (and optional session token) to an AWS principal.
type PrincipalResolver interface {
	ResolvePrincipal(ctx context.Context, accessKeyID, sessionToken string) (*Principal, bool)
}

// PrincipalResolverChain is a slice of PrincipalResolvers evaluated in order.
type PrincipalResolverChain []PrincipalResolver

// ResolvePrincipal evaluates each resolver in the chain until one returns a principal.
func (c PrincipalResolverChain) ResolvePrincipal(
	ctx context.Context,
	accessKeyID, sessionToken string,
) (*Principal, bool) {
	for _, r := range c {
		if r == nil {
			continue
		}

		if p, ok := r.ResolvePrincipal(ctx, accessKeyID, sessionToken); ok && p != nil {
			return p, true
		}
	}

	return nil, false
}

// Metadata carries AWS request-scoped identity and routing fields.
type Metadata struct {
	// Principal is the resolved IAM/STS identity of the caller.
	Principal *Principal
	// Account is the 12-digit AWS account ID.
	Account string
	// Region is the AWS region (e.g. "us-east-1"). Empty for global services.
	Region string
	// Partition is the AWS partition (aws, aws-cn, aws-us-gov).
	Partition string
	// RequestID is the X-Amz-Request-Id correlation value.
	RequestID string
	// AccessKeyID is the AWS access key ID extracted from the SigV4 credential scope.
	AccessKeyID string
	// SecurityToken is the session token extracted from X-Amz-Security-Token.
	SecurityToken string
	// Service is the AWS service name extracted from the SigV4 credential scope.
	Service string
}

// DefaultAccount is the gopherstack default 12-digit account ID.
const DefaultAccount = "000000000000"

// DefaultPartition is the public AWS commercial partition.
const DefaultPartition = "aws"

// Key is the context key under which Metadata is stored. Exported so callers
// that want raw ctxval access (e.g. middleware that wraps Set with logging)
// can reuse it.
var Key = ctxval.NewKey[*Metadata]("awsmeta") //nolint:gochecknoglobals // existing issue.

// Set returns a child context carrying m. Passing nil is a no-op.
func Set(ctx context.Context, m *Metadata) context.Context {
	if m == nil {
		return ctx
	}

	return Key.Set(ctx, m)
}

// WithRegion returns ctx carrying a copy of its metadata with Region set; an empty region leaves ctx unchanged.
func WithRegion(ctx context.Context, region string) context.Context {
	if region == "" {
		return ctx
	}

	m := *Get(ctx)
	m.Region = region

	return Set(ctx, &m)
}

// Get returns the metadata carried on ctx, or a *Metadata with default Account
// and Partition fields when none was set. The return is never nil so callers
// can dereference fields without a guard.
func Get(ctx context.Context) *Metadata {
	if m, ok := Key.Get(ctx); ok && m != nil {
		return m
	}

	return defaults()
}

func lookup(ctx context.Context) *Metadata {
	if m, ok := Key.Get(ctx); ok {
		return m
	}

	return nil
}

// Region returns Get(ctx).Region.
func Region(ctx context.Context) string {
	if m := lookup(ctx); m != nil {
		return m.Region
	}

	return ""
}

// Account returns Get(ctx).Account.
func Account(ctx context.Context) string {
	if m := lookup(ctx); m != nil {
		return m.Account
	}

	return DefaultAccount
}

// Partition returns Get(ctx).Partition.
func Partition(ctx context.Context) string {
	if m := lookup(ctx); m != nil {
		return m.Partition
	}

	return DefaultPartition
}

// AccessKeyID returns Get(ctx).AccessKeyID.
func AccessKeyID(ctx context.Context) string {
	if m := lookup(ctx); m != nil {
		return m.AccessKeyID
	}

	return ""
}

// Service returns Get(ctx).Service.
func Service(ctx context.Context) string {
	if m := lookup(ctx); m != nil {
		return m.Service
	}

	return ""
}

// GetPrincipal returns the Principal associated with ctx, or nil if unauthenticated/unresolved.
func GetPrincipal(ctx context.Context) *Principal {
	if m := lookup(ctx); m != nil {
		return m.Principal
	}

	return nil
}

// CallerAccount returns the account the request is known to come from and
// whether that identity is explicit: a resolved principal, or any account
// other than DefaultAccount (header or 12-digit access key). Anonymous
// default-account requests report ok=false so callers can stay permissive.
func CallerAccount(ctx context.Context) (string, bool) {
	if p := GetPrincipal(ctx); p != nil && p.AccountID != "" {
		return p.AccountID, true
	}

	if acct := Account(ctx); acct != DefaultAccount {
		return acct, true
	}

	return "", false
}

// CallerArn returns the ARN of the calling principal, or empty string.
func CallerArn(ctx context.Context) string {
	if p := GetPrincipal(ctx); p != nil {
		return p.Arn
	}

	return ""
}

// UserName returns the username of the calling principal, or empty string.
func UserName(ctx context.Context) string {
	if p := GetPrincipal(ctx); p != nil {
		return p.UserName
	}

	return ""
}

// UserID returns the unique user ID of the calling principal, or empty string.
func UserID(ctx context.Context) string {
	if p := GetPrincipal(ctx); p != nil {
		return p.UserID
	}

	return ""
}

// FromRequest builds a Metadata from r. defaultRegion is applied when no
// region is derivable from the SigV4 scope. Always returns non-nil with
// Account and Partition populated. Account precedence: X-Amz-Account-Id header,
// then a 12-digit access key ID, then DefaultAccount; the principal middleware
// further prefers the account of an STS session principal over the AKID.
func FromRequest(r *http.Request, defaultRegion string) *Metadata {
	if r == nil {
		m := defaults()
		m.Region = httputils.SanitizeHeaderString(defaultRegion)

		return m
	}

	accessKeyID, region, service := httputils.SigV4RequestFields(r, defaultRegion)

	m := &Metadata{
		Account:       DefaultAccount,
		Region:        region,
		Partition:     arn.PartitionForRegion(region),
		RequestID:     httputils.SanitizeHeaderString(httputils.HeaderValue(r.Header, "X-Amz-Request-Id")),
		AccessKeyID:   accessKeyID,
		SecurityToken: httputils.ExtractSecurityTokenFromRequest(r),
		Service:       service,
	}

	if id, ok := AccountFromAccessKey(accessKeyID); ok {
		m.Account = id
	}

	if v := httputils.HeaderValue(r.Header, AccountHeader); v != "" {
		m.Account = httputils.SanitizeHeaderString(v)
	}

	return m
}

// AccountHeader is the non-AWS request header that explicitly selects the account.
const AccountHeader = "X-Amz-Account-Id"

const accountIDLen = 12

// AccountFromAccessKey returns accessKeyID as an account ID when it is exactly 12 ASCII digits.
func AccountFromAccessKey(accessKeyID string) (string, bool) {
	if len(accessKeyID) != accountIDLen {
		return "", false
	}

	for i := range len(accessKeyID) {
		if accessKeyID[i] < '0' || accessKeyID[i] > '9' {
			return "", false
		}
	}

	return accessKeyID, true
}

func defaults() *Metadata {
	return &Metadata{
		Account:   DefaultAccount,
		Partition: DefaultPartition,
	}
}
