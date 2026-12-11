package dataplane_test

import (
	"net"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
)

func TestCacheKeyStableForCompositeKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		key  map[string]types.AttributeValue
		name string
	}{
		{
			name: "hash and range",
			key: map[string]types.AttributeValue{
				"pk": &types.AttributeValueMemberS{Value: "a"},
				"sk": &types.AttributeValueMemberN{Value: "1"},
			},
		},
		{
			name: "many attributes",
			key: map[string]types.AttributeValue{
				"a": &types.AttributeValueMemberS{Value: "1"},
				"b": &types.AttributeValueMemberS{Value: "2"},
				"c": &types.AttributeValueMemberS{Value: "3"},
				"d": &types.AttributeValueMemberB{Value: []byte("4")},
				"e": &types.AttributeValueMemberN{Value: "5"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := dataplane.CacheKeyForTest("tbl", tt.key)

			for range 200 {
				require.Equal(t, first, dataplane.CacheKeyForTest("tbl", tt.key))
			}
		})
	}
}

func TestResolveAdvertised(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		host    string
		want    net.IP
		wantErr bool
	}{
		{name: "ipv6", host: "::1", want: net.IPv6loopback},
		{name: "bracketed ipv6", host: "[::1]", want: net.IPv6loopback},
		{name: "ipv4", host: "127.0.0.1", want: net.IPv4(127, 0, 0, 1).To4()},
		{name: "localhost", host: "localhost"},
		{name: "unresolvable", host: "nonexistent.invalid", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dataplane.ResolveAdvertisedForTest(tt.host)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			require.NotEmpty(t, got)

			if tt.want != nil {
				assert.True(t, tt.want.Equal(net.IP(got)), "got %v", net.IP(got))
			}
		})
	}
}

func TestCacheKeyInjective(t *testing.T) {
	t.Parallel()

	str := func(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
	num := func(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }

	tests := []struct {
		a, b         map[string]types.AttributeValue
		name         string
		tableA, tblB string
	}{
		{
			name:   "delimiter in values",
			tableA: "t", tblB: "t",
			a: map[string]types.AttributeValue{"pk": str("a"), "sk": str("x|sk=y")},
			b: map[string]types.AttributeValue{"pk": str("a|sk=x"), "sk": str("y")},
		},
		{
			name:   "string vs number",
			tableA: "t", tblB: "t",
			a: map[string]types.AttributeValue{"pk": str("1")},
			b: map[string]types.AttributeValue{"pk": num("1")},
		},
		{
			name:   "table and attribute boundary",
			tableA: "t|pk=x", tblB: "t",
			a: map[string]types.AttributeValue{"pk": str("y")},
			b: map[string]types.AttributeValue{"x|pk": str("y")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.NotEqual(t, dataplane.CacheKeyForTest(tt.tableA, tt.a), dataplane.CacheKeyForTest(tt.tblB, tt.b))
		})
	}
}
