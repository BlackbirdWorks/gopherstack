package acm_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/acm"
)

func TestARNAddressedOperationsCheckCallerAccount(t *testing.T) {
	t.Parallel()

	const (
		owner = "111111111111"
		other = "222222222222"
	)

	ops := map[string]func(ctx context.Context, b *acm.InMemoryBackend, arn string) error{
		"describe": func(ctx context.Context, b *acm.InMemoryBackend, arn string) error {
			_, err := b.DescribeCertificate(ctx, arn)

			return err
		},
		"get": func(ctx context.Context, b *acm.InMemoryBackend, arn string) error {
			_, _, err := b.GetCertificate(ctx, arn)

			return err
		},
		"delete": func(ctx context.Context, b *acm.InMemoryBackend, arn string) error {
			return b.DeleteCertificate(ctx, arn)
		},
		"update options": func(ctx context.Context, b *acm.InMemoryBackend, arn string) error {
			return b.UpdateCertificateOptions(ctx, arn, "DISABLED")
		},
		"resend validation": func(ctx context.Context, b *acm.InMemoryBackend, arn string) error {
			return b.ResendValidationEmail(ctx, arn, "example.com", "example.com")
		},
	}

	for name, op := range ops {
		for _, tt := range []struct {
			caller  string
			wantErr bool
		}{{caller: owner}, {caller: other, wantErr: true}} {
			t.Run(name+" as "+tt.caller, func(t *testing.T) {
				t.Parallel()

				b := acm.NewInMemoryBackend(owner, "us-east-1")
				cert, err := b.RequestCertificate(
					callCtx(owner, "us-east-1"), "example.com", "", "", "", "", "", "", nil,
				)
				require.NoError(t, err)

				err = op(callCtx(tt.caller, "us-east-1"), b, cert.ARN)

				if tt.wantErr {
					require.ErrorIs(t, err, acm.ErrCertNotFound)

					return
				}

				assert.NotErrorIs(t, err, acm.ErrCertNotFound)
			})
		}
	}
}
