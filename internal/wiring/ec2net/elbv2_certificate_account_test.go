package ec2net

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	acmbackend "github.com/blackbirdworks/gopherstack/services/acm"
)

func TestELBv2CertificateResolverUsesListenerAccount(t *testing.T) {
	t.Parallel()

	const (
		def   = "000000000000"
		owner = "222222222222"
		other = "333333333333"
	)

	tests := []struct {
		name      string
		ownerARN  string
		wantFound bool
	}{
		{
			name:      "same account",
			ownerARN:  arn.Build("elasticloadbalancing", "us-east-1", owner, "loadbalancer/app/x/1"),
			wantFound: true,
		},
		{
			name:     "other account",
			ownerARN: arn.Build("elasticloadbalancing", "us-east-1", other, "loadbalancer/app/x/1"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := acmbackend.NewInMemoryBackend(def, "us-east-1")
			ctx := awsmeta.Set(context.Background(), &awsmeta.Metadata{Account: owner})
			cert, err := b.RequestCertificate(ctx, "example.com", "", "", "", "", "", "", nil)
			require.NoError(t, err)

			a := &elbv2CertificateResolverAdapter{acmBackend: b}
			assert.Equal(t, tt.wantFound, a.ResolveCertificate(tt.ownerARN, cert.ARN))

			listener := arn.Build("elasticloadbalancing", "us-east-1", owner, "listener/app/x/1/2")
			a.AddInUseBy(cert.ARN, listener)

			got, err := b.DescribeCertificate(ctx, cert.ARN)
			require.NoError(t, err)
			assert.Equal(t, []string{listener}, got.InUseBy)

			a.RemoveInUseBy(cert.ARN, listener)

			got, err = b.DescribeCertificate(ctx, cert.ARN)
			require.NoError(t, err)
			assert.Empty(t, got.InUseBy)
		})
	}
}
