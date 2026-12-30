package memorydb

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsarn "github.com/aws/aws-sdk-go-v2/aws/arn"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/blackbirdworks/gopherstack/services/iam"
)

// IAMIdentityProvider is the slice of the IAM backend that token verification needs.
type IAMIdentityProvider interface {
	ListAllAccessKeys() []iam.AccessKey
	GetUserByAccessKeyID(accessKeyID string) (*iam.User, error)
	GetPoliciesForUser(userName string) ([]string, error)
}

// IAMAuthConfig wires IAM-token verification to the credential store.
type IAMAuthConfig struct {
	Identities IAMIdentityProvider
	// Enforce evaluates memorydb:Connect on the cluster and the user against the caller's policies.
	Enforce bool
}

// IAMAuthResolver returns the current IAM wiring; it is called per connection so IAM may be created later.
type IAMAuthResolver func() IAMAuthConfig

// SetIAMAuth registers the resolver consulted for every IAM-token AUTH on an embedded cluster.
func (b *InMemoryBackend) SetIAMAuth(r IAMAuthResolver) {
	b.mu.Lock("SetIAMAuth")
	defer b.mu.Unlock()

	b.iamAuth = r
}

func (b *InMemoryBackend) iamAuthConfig() *IAMAuthConfig {
	b.mu.RLock("iamAuthConfig")
	r := b.iamAuth
	b.mu.RUnlock()

	if r == nil {
		return nil
	}

	cfg := r()

	return &cfg
}

type iamTarget struct {
	clusterARN, userARN, cluster, user, region string
}

// iamPrincipalAllowed verifies the token signature against the caller's secret key and, when enforcement is on,
// requires memorydb:Connect on both the cluster and the user. Without IAM wiring only the token shape counts.
func iamPrincipalAllowed(cfg *IAMAuthConfig, token string, t iamTarget) bool {
	if cfg == nil || cfg.Identities == nil {
		return true
	}

	q, host, ok := tokenQuery(token)
	if !ok {
		return false
	}

	accessKey, _, _ := strings.Cut(q.Get("X-Amz-Credential"), "/")

	for _, ak := range cfg.Identities.ListAllAccessKeys() {
		if ak.AccessKeyID != accessKey || (ak.Status != "" && ak.Status != "Active") {
			continue
		}

		if !signatureMatches(q, host, accessKey, ak.SecretAccessKey, t.region) {
			return false
		}

		return !cfg.Enforce || connectAllowed(cfg, accessKey, t)
	}

	return false
}

func tokenQuery(token string) (url.Values, string, bool) {
	if !strings.Contains(token, "://") {
		token = "http://" + token
	}

	u, err := url.Parse(token)
	if err != nil {
		return nil, "", false
	}

	return u.Query(), u.Host, true
}

func signatureMatches(q url.Values, host, accessKey, secret, region string) bool {
	signedAt, err := time.Parse(iamTokenDateLayout, q.Get("X-Amz-Date"))
	if err != nil {
		return false
	}

	rest := url.Values{}

	for k, v := range q {
		switch k {
		case "X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date", "X-Amz-SignedHeaders", "X-Amz-Signature":
		default:
			rest[k] = v
		}
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+host+"/?"+rest.Encode(), nil)
	if err != nil {
		return false
	}

	empty := sha256.Sum256(nil)
	creds := aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secret}

	signed, _, err := v4.NewSigner().PresignHTTP(
		context.Background(), creds, req, hex.EncodeToString(empty[:]), iamSigningService, region, signedAt)
	if err != nil {
		return false
	}

	su, err := url.Parse(signed)

	return err == nil && hmac.Equal([]byte(su.Query().Get("X-Amz-Signature")), []byte(q.Get("X-Amz-Signature")))
}

func connectAllowed(cfg *IAMAuthConfig, accessKey string, t iamTarget) bool {
	user, err := cfg.Identities.GetUserByAccessKeyID(accessKey)
	if err != nil {
		return false
	}

	docs, err := cfg.Identities.GetPoliciesForUser(user.UserName)
	if err != nil {
		return false
	}

	cc := iam.ConditionContext{PrincipalARN: user.Arn, RequestedRegion: t.region, SecureTransport: "true"}
	if parsed, perr := awsarn.Parse(user.Arn); perr == nil {
		cc.PrincipalAccount = parsed.AccountID
	}

	for _, res := range []string{t.clusterARN, t.userARN} {
		if iam.EvaluatePolicies(docs, "memorydb:Connect", res, cc) != iam.EvalAllow {
			return false
		}
	}

	return true
}
