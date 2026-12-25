package ec2_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func TestRemoveKeyPair_ByID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		byName   bool
		staleID  bool
		wantKept bool
	}{
		{name: "by name", byName: true},
		{name: "current id"},
		{name: "stale id", staleID: true, wantKept: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := ec2.NewInMemoryBackend("000000000000", "us-east-1")
			old, err := b.CreateKeyPair("k", nil)
			require.NoError(t, err)
			require.NoError(t, b.DeleteKeyPair("k"))

			cur, err := b.CreateKeyPair("k", map[string]string{"env": "prod"})
			require.NoError(t, err)

			name, id := "", cur.KeyPairID
			if tt.byName {
				name, id = "k", ""
			}

			if tt.staleID {
				id = old.KeyPairID
			}

			got, err := b.RemoveKeyPair(name, id)

			if tt.wantKept {
				require.ErrorIs(t, err, ec2.ErrKeyPairNotFound)
				require.Len(t, b.DescribeKeyPairs(nil), 1)
				assert.Equal(t, map[string]string{"env": "prod"}, b.TagsForResource(cur.KeyPairID))

				return
			}

			require.NoError(t, err)
			assert.Equal(t, cur.KeyPairID, got)
			assert.Empty(t, b.DescribeKeyPairs(nil))
			assert.Empty(t, b.TagsForResource(cur.KeyPairID))
		})
	}
}

func TestKeyPairTags_RestoreNameEqualsOtherID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		tagA map[string]string
		tagB map[string]string
		name string
	}{
		{name: "both tagged", tagA: map[string]string{"a": "1"}, tagB: map[string]string{"b": "2"}},
		{name: "only a tagged", tagA: map[string]string{"a": "1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := ec2.NewInMemoryBackend("000000000000", "us-east-1")
			a, err := src.CreateKeyPair("a", tt.tagA)
			require.NoError(t, err)

			bp, err := src.CreateKeyPair(a.KeyPairID, tt.tagB)
			require.NoError(t, err)

			var snap map[string]jsontext.Value
			require.NoError(t, json.Unmarshal(src.Snapshot(t.Context()), &snap, jsonx.V1()))
			data, err := json.Marshal(snap, jsonx.V1())
			require.NoError(t, err)

			dst := ec2.NewInMemoryBackend("000000000000", "us-east-1")
			require.NoError(t, dst.Restore(t.Context(), data))

			assert.Equal(t, tt.tagA, dst.TagsForResource(a.KeyPairID))

			if tt.tagB != nil {
				assert.Equal(t, tt.tagB, dst.TagsForResource(bp.KeyPairID))
			}
		})
	}
}
