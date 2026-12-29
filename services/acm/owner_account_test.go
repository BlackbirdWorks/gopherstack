package acm_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/acm"
)

func TestJanitorTransitionsCertificatesOfEveryAccount(t *testing.T) {
	t.Parallel()

	const other = "222222222222"

	tests := []struct {
		name   string
		want   string
		expire bool
	}{
		{name: "pending times out", want: "VALIDATION_TIMED_OUT"},
		{name: "issued expires", want: "EXPIRED", expire: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				b := acm.NewInMemoryBackend("000000000000", "us-east-1")
				ctx := callCtx(other, "us-east-1")

				cert, err := b.RequestCertificate(ctx, "owned.example.com", "", "DNS", "", "", "", "", nil)
				require.NoError(t, err)

				if tt.expire {
					time.Sleep(150 * time.Millisecond)
					synctest.Wait()
					b.BackdateCertForTest("us-east-1", cert.ARN, cert.CreatedAt, time.Now().UTC().Add(-time.Hour))
				} else {
					b.SetAutoValidateDelayForTest(time.Hour)
					cert, err = b.RequestCertificate(ctx, "stuck.example.com", "", "DNS", "", "", "", "", nil)
					require.NoError(t, err)
					b.BackdateCertForTest("us-east-1", cert.ARN, time.Now().UTC().Add(-73*time.Hour), cert.NotAfter)
				}

				b.SweepJanitorOnceForTest()

				got, err := b.DescribeCertificate(ctx, cert.ARN)
				require.NoError(t, err)
				assert.Equal(t, tt.want, got.Status)
			})
		})
	}
}

func TestCertExistsChecksCallerAccount(t *testing.T) {
	t.Parallel()

	const (
		owner = "111111111111"
		other = "222222222222"
	)

	tests := []struct {
		name   string
		caller string
		want   bool
	}{
		{name: "owner", caller: owner, want: true},
		{name: "other account", caller: other},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := acm.NewInMemoryBackend(owner, "us-east-1")
			cert, err := b.RequestCertificate(callCtx(owner, "us-east-1"), "example.com", "", "", "", "", "", "", nil)
			require.NoError(t, err)

			assert.Equal(t, tt.want, b.CertExists(callCtx(tt.caller, "us-east-1"), cert.ARN))
			assert.False(t, b.CertExists(context.Background(), cert.ARN+"-missing"))
		})
	}
}
