package iam_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/iam"
)

func TestManagedPolicyDocumentResolvesInOwningAccount(t *testing.T) {
	t.Parallel()

	const (
		other = "222222222222"
		doc   = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
	)

	tests := []struct {
		arn    func(t *testing.T, root *iam.InMemoryBackend) string
		name   string
		wantOK bool
	}{
		{
			name: "default account customer policy", wantOK: true,
			arn: func(t *testing.T, root *iam.InMemoryBackend) string {
				t.Helper()

				p, err := root.CreatePolicy("p", "/", doc)
				require.NoError(t, err)

				return p.Arn
			},
		},
		{
			name: "other account customer policy", wantOK: true,
			arn: func(t *testing.T, root *iam.InMemoryBackend) string {
				t.Helper()

				p, err := root.ForAccount(other).CreatePolicy("p", "/", doc)
				require.NoError(t, err)

				return p.Arn
			},
		},
		{
			name: "aws managed policy", wantOK: true,
			arn: func(*testing.T, *iam.InMemoryBackend) string {
				return "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"
			},
		},
		{
			name: "unknown account",
			arn: func(*testing.T, *iam.InMemoryBackend) string {
				return "arn:aws:iam::333333333333:policy/p"
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := iam.NewInMemoryBackend()
			got, ok := root.ManagedPolicyDocument(tt.arn(t, root))

			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantOK, got != "")
		})
	}
}
