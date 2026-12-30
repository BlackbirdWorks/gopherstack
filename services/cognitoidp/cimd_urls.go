package cognitoidp

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/httpclient"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/page"
)

const (
	cimdActionRefresh    = "REFRESH"
	cimdActionInvalidate = "INVALIDATE"
	cimdFetchTimeout     = 5 * time.Second
	cimdMaxDocumentBytes = 64 << 10
	cimdDefaultCacheSecs = 86400
)

// CIMDFetcher retrieves a client metadata document.
type CIMDFetcher func(ctx context.Context, rawURL string) ([]byte, error)

// ClientMetadataURL is a cached client metadata document of a CIMD policy.
type ClientMetadataURL struct {
	CachedAt   time.Time `json:"cachedAt"`
	ExpiresAt  time.Time `json:"expiresAt"`
	UserPoolID string    `json:"userPoolId"`
	PolicyID   string    `json:"policyId"`
	URL        string    `json:"url"`
	Document   string    `json:"document"`
}

func clientMetadataURLKey(v *ClientMetadataURL) string {
	return cimdPolicyKey(v.UserPoolID, v.PolicyID) + ":" + v.URL
}

var cimdHTTPClient = httpclient.New(cimdFetchTimeout) //nolint:gochecknoglobals // one pooled client per service package

func defaultCIMDFetch(ctx context.Context, rawURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Accept", "application/json")

	client := *cimdHTTPClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: status %d", errCIMDFetch, resp.StatusCode)
	}

	return io.ReadAll(io.LimitReader(resp.Body, cimdMaxDocumentBytes))
}

var errCIMDFetch = errors.New("client metadata document fetch failed")

// SetCIMDFetcher overrides how client metadata documents are retrieved.
func (b *InMemoryBackend) SetCIMDFetcher(f CIMDFetcher) { b.cimdFetcher.Store(&f) }

func (b *InMemoryBackend) fetcher() CIMDFetcher {
	if f := b.cimdFetcher.Load(); f != nil && *f != nil {
		return *f
	}

	return defaultCIMDFetch
}

const cimdExactMatchRank = 1 << 20

func cimdURLMatches(patterns []string, rawURL string) bool {
	return cimdMatchRank(patterns, rawURL) >= 0
}

// cimdMatchRank scores how specifically patterns match rawURL: an exact URL beats a wildcard, and a
// longer literal prefix beats a shorter one. It is -1 when nothing matches.
func cimdMatchRank(patterns []string, rawURL string) int {
	rank := -1

	for _, p := range patterns {
		ok, _ := path.Match(p, rawURL)
		if !ok && (!strings.HasSuffix(p, "*") || !strings.HasPrefix(rawURL, strings.TrimSuffix(p, "*"))) {
			continue
		}

		r := cimdExactMatchRank
		if p != rawURL {
			r = strings.IndexAny(p, "*?[")
			if r < 0 {
				r = len(p)
			}
		}

		rank = max(rank, r)
	}

	return rank
}

func validateCIMDDocument(rawURL string, doc []byte) error {
	var m struct {
		ClientID     string   `json:"client_id"`
		RedirectURIs []string `json:"redirect_uris"`
	}

	if err := json.Unmarshal(doc, &m, jsonx.V1()); err != nil {
		return fmt.Errorf("%w: the client metadata document is not a valid JSON object", ErrInvalidParameter)
	}

	if m.ClientID != rawURL {
		return fmt.Errorf("%w: the client_id of the client metadata document must equal its URL", ErrInvalidParameter)
	}

	if len(m.RedirectURIs) == 0 {
		return fmt.Errorf("%w: the client metadata document needs redirect_uris", ErrInvalidParameter)
	}

	return nil
}

func validateCIMDURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("%w: URL %q must be an HTTPS URL", ErrInvalidParameter, raw)
	}

	return nil
}

// UpdateClientMetadataURLState refreshes or invalidates the cached client metadata document of a URL.
func (b *InMemoryBackend) UpdateClientMetadataURLState(
	ctx context.Context,
	userPoolID, policyID, rawURL, action string,
) error {
	if action != cimdActionRefresh && action != cimdActionInvalidate {
		return fmt.Errorf("%w: Action must be REFRESH or INVALIDATE", ErrInvalidParameter)
	}

	if err := validateCIMDURL(rawURL); err != nil {
		return err
	}

	b.mu.RLock("UpdateClientMetadataURLState")
	p, err := b.cimdPolicyLocked(userPoolID, policyID)

	var patterns []string

	var ttl time.Duration

	if err == nil {
		patterns, ttl = slices.Clone(p.URLPatterns), cimdTTL(p)
	}

	b.mu.RUnlock()

	if err != nil {
		return err
	}

	if !cimdURLMatches(patterns, rawURL) {
		return fmt.Errorf("%w: URL %q does not match a URL pattern of the policy", ErrInvalidParameter, rawURL)
	}

	if action == cimdActionInvalidate {
		return b.invalidateClientMetadataURL(userPoolID, policyID, rawURL)
	}

	doc, ferr := b.fetcher()(ctx, rawURL)
	if ferr != nil {
		return fmt.Errorf("%w: could not retrieve the client metadata document: %w", ErrInvalidParameter, ferr)
	}

	if vErr := validateCIMDDocument(rawURL, doc); vErr != nil {
		return vErr
	}

	return b.storeClientMetadataURL(userPoolID, policyID, rawURL, doc, ttl)
}

func cimdTTL(p *CIMDPolicy) time.Duration {
	if p.CacheDuration > 0 {
		return time.Duration(p.CacheDuration) * time.Second
	}

	return cimdDefaultCacheSecs * time.Second
}

func (b *InMemoryBackend) storeClientMetadataURL(poolID, policyID, rawURL string, doc []byte, ttl time.Duration) error {
	b.mu.Lock("UpdateClientMetadataURLState")
	defer b.mu.Unlock()

	if _, err := b.cimdPolicyLocked(poolID, policyID); err != nil {
		return err
	}

	now := time.Now().UTC()
	b.clientMetadataURLs.Put(&ClientMetadataURL{
		UserPoolID: poolID, PolicyID: policyID, URL: rawURL, Document: string(doc),
		CachedAt: now, ExpiresAt: now.Add(ttl),
	})

	return nil
}

func (b *InMemoryBackend) invalidateClientMetadataURL(poolID, policyID, rawURL string) error {
	b.mu.Lock("UpdateClientMetadataURLState")
	defer b.mu.Unlock()

	key := cimdPolicyKey(poolID, policyID) + ":" + rawURL
	if _, ok := b.clientMetadataURLs.Get(key); !ok {
		return fmt.Errorf("%w: URL %q is not cached for policy %q", ErrCIMDPolicyNotFound, rawURL, policyID)
	}

	b.clientMetadataURLs.Delete(key)

	return nil
}

// ListClientMetadataURLs lists the cached, unexpired client metadata document URLs of a CIMD policy.
func (b *InMemoryBackend) ListClientMetadataURLs(
	userPoolID, policyID string, limit int, nextToken string,
) ([]ClientMetadataURL, string, error) {
	b.mu.RLock("ListClientMetadataURLs")
	defer b.mu.RUnlock()

	if _, err := b.cimdPolicyLocked(userPoolID, policyID); err != nil {
		return nil, "", err
	}

	now := time.Now()
	all := make([]ClientMetadataURL, 0)

	for _, v := range b.clientMetadataURLs.All() {
		if v.UserPoolID == userPoolID && v.PolicyID == policyID && v.ExpiresAt.After(now) {
			all = append(all, *v)
		}
	}

	slices.SortFunc(all, func(a, c ClientMetadataURL) int { return strings.Compare(a.URL, c.URL) })

	pg := page.New(all, nextToken, limit, cognitoMaxResultsCap)

	return pg.Data, pg.Next, nil
}

// cimdPolicyForURL returns the policy whose patterns match rawURL, with its cached document when still fresh.
func (b *InMemoryBackend) cimdPolicyForURL(rawURL, poolID string) (*CIMDPolicy, *UserPoolClient, []byte) {
	b.mu.RLock("CIMDPolicyForURL")
	defer b.mu.RUnlock()

	policies := b.cimdPolicies.All()
	rank := func(p *CIMDPolicy) int { return cimdMatchRank(p.URLPatterns, rawURL) }

	slices.SortFunc(policies, func(a, c *CIMDPolicy) int {
		return cmp.Or(
			cmp.Compare(rank(c), rank(a)),
			strings.Compare(a.UserPoolID+":"+a.PolicyID, c.UserPoolID+":"+c.PolicyID),
		)
	})

	for _, p := range policies {
		if rank(p) < 0 || (poolID != "" && p.UserPoolID != poolID) {
			continue
		}

		base, ok := b.clients.Get(p.ClientID)
		if !ok || len(clientSecrets(base)) > 0 {
			continue
		}

		cp := *base

		var doc []byte

		if c, hit := b.clientMetadataURLs.Get(cimdPolicyKey(p.UserPoolID, p.PolicyID) + ":" + rawURL); hit &&
			c.ExpiresAt.After(time.Now()) {
			doc = []byte(c.Document)
		}

		return p.clone(), &cp, doc
	}

	return nil, nil, nil
}

// cimdClient resolves a URL client_id through a CIMD policy: the cache is filled on a miss and the
// document's redirect_uris replace the app client's callback URLs.
func (b *InMemoryBackend) cimdClient(rawURL, poolID string) (*UserPoolClient, bool) {
	policy, client, doc := b.cimdPolicyForURL(rawURL, poolID)
	if policy == nil {
		return nil, false
	}

	if doc == nil {
		ctx, cancel := context.WithTimeout(context.Background(), cimdFetchTimeout)
		defer cancel()

		fetched, err := b.fetcher()(ctx, rawURL)
		if err != nil || validateCIMDDocument(rawURL, fetched) != nil {
			return nil, false
		}

		if b.storeClientMetadataURL(policy.UserPoolID, policy.PolicyID, rawURL, fetched, cimdTTL(policy)) != nil {
			return nil, false
		}

		doc = fetched
	}

	var meta struct {
		RedirectURIs []string `json:"redirect_uris"`
	}

	if json.Unmarshal(doc, &meta, jsonx.V1()) != nil {
		return nil, false
	}

	client.CallbackURLs = meta.RedirectURIs
	client.ClientSecret, client.ExtraClientSecrets = "", nil

	return client, true
}
