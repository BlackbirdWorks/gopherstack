package cognitoidp

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCIMDPolicySelection(t *testing.T) {
	t.Parallel()

	const target = "https://clients.example/app.json"

	tests := []struct {
		name       string
		poolID     string
		wantPolicy string
		secret     string
	}{
		{name: "first pool wins without a hint", wantPolicy: "cimd-a"},
		{name: "hint selects its own pool", poolID: "pool-2", wantPolicy: "cimd-b"},
		{name: "unknown pool matches nothing", poolID: "pool-3"},
		{name: "confidential base client is skipped", secret: "s3cret"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend("000000000000", "us-east-1", "http://localhost")
			b.clients.Put(&UserPoolClient{ClientID: "client-1", UserPoolID: "pool-1", ClientSecret: tt.secret})
			b.clients.Put(&UserPoolClient{ClientID: "client-2", UserPoolID: "pool-2", ClientSecret: tt.secret})
			b.cimdPolicies.Put(&CIMDPolicy{
				PolicyID:    "cimd-a",
				UserPoolID:  "pool-1",
				ClientID:    "client-1",
				URLPatterns: []string{"https://clients.example/*"},
			})
			b.cimdPolicies.Put(&CIMDPolicy{
				PolicyID:    "cimd-b",
				UserPoolID:  "pool-2",
				ClientID:    "client-2",
				URLPatterns: []string{"https://clients.example/*"},
			})

			for range 40 {
				p, c, _ := b.cimdPolicyForURL(target, tt.poolID)
				if tt.wantPolicy == "" {
					assert.Nil(t, p)

					continue
				}

				require.NotNil(t, p)
				assert.Equal(t, tt.wantPolicy, p.PolicyID)
				assert.NotEmpty(t, c.ClientID)
			}
		})
	}
}

func TestCIMDPolicyRequiresPublicClient(t *testing.T) {
	t.Parallel()

	b := NewInMemoryBackend("000000000000", "us-east-1", "http://localhost")
	pool, err := b.CreateUserPool("p")
	require.NoError(t, err)

	secret, err := b.CreateUserPoolClientWithOpts(pool.ID, "web", UserPoolClientOptions{GenerateSecret: true})
	require.NoError(t, err)

	_, err = b.CreateCIMDPolicy(pool.ID, secret.ClientID, "pol", []string{"https://clients.example/*"}, nil)
	require.ErrorIs(t, err, ErrInvalidParameter)
}

func TestCIMDPolicySpecificityOrdersOverlaps(t *testing.T) {
	t.Parallel()

	const target = "https://clients.example/app.json"

	tests := []struct {
		patterns map[string][]string
		name     string
		wantID   string
	}{
		{name: "exact beats wildcard", wantID: "cimd-z",
			patterns: map[string][]string{"cimd-a": {"https://clients.example/*"}, "cimd-z": {target}}},
		{
			name:   "longer prefix beats shorter",
			wantID: "cimd-z",
			patterns: map[string][]string{
				"cimd-a": {"https://clients.example/*"},
				"cimd-z": {"https://clients.example/app*"},
			},
		},
		{
			name:   "tie falls back to policy id",
			wantID: "cimd-a",
			patterns: map[string][]string{
				"cimd-a": {"https://clients.example/*"},
				"cimd-z": {"https://clients.example/*"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend("000000000000", "us-east-1", "http://localhost")
			b.clients.Put(&UserPoolClient{ClientID: "client-1", UserPoolID: "pool-1"})

			for id, patterns := range tt.patterns {
				b.cimdPolicies.Put(
					&CIMDPolicy{PolicyID: id, UserPoolID: "pool-1", ClientID: "client-1", URLPatterns: patterns},
				)
			}

			p, _, _ := b.cimdPolicyForURL(target, "")
			require.NotNil(t, p)
			assert.Equal(t, tt.wantID, p.PolicyID)
		})
	}
}

func TestCIMDPolicyKeepsClientPublic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		act  func(t *testing.T, b *InMemoryBackend, poolID string, policy CIMDPolicyView, secret *UserPoolClient) error
		name string
	}{
		{name: "update to confidential client", act: func(_ *testing.T, b *InMemoryBackend, poolID string,
			p CIMDPolicyView, secret *UserPoolClient,
		) error {
			_, err := b.UpdateCIMDPolicy(poolID, p.PolicyID, secret.ClientID, p.URLPatterns, nil, nil)

			return err
		}},
		{name: "add secret to policy client", act: func(_ *testing.T, b *InMemoryBackend, poolID string,
			p CIMDPolicyView, _ *UserPoolClient,
		) error {
			_, err := b.AddUserPoolClientSecret(poolID, p.ClientID)

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := NewInMemoryBackend("000000000000", "us-east-1", "http://localhost")
			pool, err := b.CreateUserPool("p")
			require.NoError(t, err)

			public, err := b.CreateUserPoolClientWithOpts(pool.ID, "spa", UserPoolClientOptions{})
			require.NoError(t, err)

			secret, err := b.CreateUserPoolClientWithOpts(pool.ID, "web", UserPoolClientOptions{GenerateSecret: true})
			require.NoError(t, err)

			p, err := b.CreateCIMDPolicy(pool.ID, public.ClientID, "pol", []string{"https://clients.example/*"}, nil)
			require.NoError(t, err)

			require.ErrorIs(t, tt.act(t, b, pool.ID, p, secret), ErrInvalidParameter)
		})
	}
}

func TestCIMDDocumentNeedsRedirectURIs(t *testing.T) {
	t.Parallel()

	const u = "https://clients.example/app.json"

	tests := []struct {
		name string
		doc  string
		ok   bool
	}{
		{name: "valid", doc: `{"client_id":"` + u + `","redirect_uris":["https://app.example/cb"]}`, ok: true},
		{name: "string redirect uris", doc: `{"client_id":"` + u + `","redirect_uris":"https://app.example/cb"}`},
		{name: "empty redirect uris", doc: `{"client_id":"` + u + `","redirect_uris":[]}`},
		{name: "missing redirect uris", doc: `{"client_id":"` + u + `"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateCIMDDocument(u, []byte(tt.doc))
			if tt.ok {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, ErrInvalidParameter)
		})
	}
}
