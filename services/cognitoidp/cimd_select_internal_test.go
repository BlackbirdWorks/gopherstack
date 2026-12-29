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
