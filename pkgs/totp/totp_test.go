package totp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/totp"
)

// RFC 6238 appendix B secret "12345678901234567890" (SHA-1), last 6 digits of the 8-digit vectors.
const rfcSecret = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"

func TestGenerate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
		unix int64
	}{
		{name: "t59", unix: 59, want: "287082"},
		{name: "t1111111109", unix: 1111111109, want: "081804"},
		{name: "t1234567890", unix: 1234567890, want: "005924"},
		{name: "t2000000000", unix: 2000000000, want: "279037"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := totp.Generate(rfcSecret, time.Unix(tt.unix, 0))
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestVerify(t *testing.T) {
	t.Parallel()

	at := time.Unix(1111111109, 0)

	tests := []struct {
		at     time.Time
		name   string
		secret string
		code   string
		want   bool
	}{
		{name: "current", secret: rfcSecret, code: "081804", at: at, want: true},
		{name: "next step", secret: rfcSecret, code: "081804", at: at.Add(-30 * time.Second), want: true},
		{name: "previous step", secret: rfcSecret, code: "081804", at: at.Add(30 * time.Second), want: true},
		{name: "two steps off", secret: rfcSecret, code: "081804", at: at.Add(61 * time.Second), want: false},
		{name: "wrong code", secret: rfcSecret, code: "000000", at: at, want: false},
		{name: "bad secret", secret: "!!!", code: "081804", at: at, want: false},
		{name: "empty secret", secret: "", code: "081804", at: at, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, totp.Verify(tt.secret, tt.code, tt.at))
		})
	}
}
