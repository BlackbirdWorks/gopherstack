package cognitoidp

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGoogleDescribedDetailsRoundTripWithoutFieldSelection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		url  string
		want string
	}{
		{name: "empty person fields", url: "https://people.googleapis.com/v1/people/me?personFields=", want: ""},
		{name: "selected person fields", url: "https://people.googleapis.com/v1/people/me?personFields=names",
			want: "https://people.googleapis.com/v1/people/me?personFields=names"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := loadOIDCConfig(t.Context(), providerTypeGoogle, map[string]string{
				detailClientID: "g", detailSecret: "s", detailIssuer: "https://accounts.google.com",
				detailAuthorize: "https://accounts.google.com/o/oauth2/v2/auth",
				detailToken:     "https://www.googleapis.com/oauth2/v4/token",
				detailJWKS:      "https://www.googleapis.com/oauth2/v3/certs", detailAttributes: tt.url,
			})
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.attributesURL)
		})
	}
}
