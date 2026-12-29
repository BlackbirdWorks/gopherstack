package app

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	acmbackend "github.com/blackbirdworks/gopherstack/services/acm"
)

func TestIoTServerCertCheckerFindsCertificateOfNonDefaultAccount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		account string
	}{
		{name: "default account", account: "000000000000"},
		{name: "other account", account: "222222222222"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := acmbackend.NewInMemoryBackend("000000000000", "us-east-1")
			ctx := awsmeta.Set(context.Background(), &awsmeta.Metadata{Account: tt.account})
			cert, err := b.RequestCertificate(ctx, "iot.example.com", "", "DNS", "", "", "", "", nil)
			require.NoError(t, err)

			_, detail := (&iotServerCertChecker{acm: b}).ServerCertificateStatus(cert.ARN)
			assert.NotEqual(t, "certificate not found", detail)
		})
	}
}
