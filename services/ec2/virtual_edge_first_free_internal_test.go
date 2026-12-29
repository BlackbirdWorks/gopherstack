package ec2

import (
	"net/netip"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFirstFreePrefixSkipsOccupiedRanges(t *testing.T) {
	t.Parallel()

	base := netip.MustParsePrefix(vengAllocPoolV6)
	pfx := netip.MustParsePrefix

	tests := []struct {
		name     string
		want     string
		occupied []netip.Prefix
		bits     int
	}{
		{name: "whole pool taken", bits: 64, occupied: []netip.Prefix{base}},
		{name: "half taken", bits: 64, occupied: []netip.Prefix{pfx("2001:db8::/33")}, want: "2001:db8:8000::/64"},
		{name: "small blocker", bits: 56, occupied: []netip.Prefix{pfx("2001:db8::/56")}, want: "2001:db8:0:100::/56"},
		{name: "free pool", bits: 52, want: "2001:db8::/52"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := firstFreePrefix(base, tt.bits, tt.occupied)
			if tt.want == "" {
				assert.False(t, ok)

				return
			}

			require.True(t, ok)
			assert.Equal(t, tt.want, got.String())
		})
	}
}
