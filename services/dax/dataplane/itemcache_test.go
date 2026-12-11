package dataplane_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
)

func cacheItem(v string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: v}}
}

func TestItemCacheExpiryAndIdentity(t *testing.T) {
	t.Parallel()

	const ttl = 100 * time.Millisecond

	tests := []struct {
		item    map[string]types.AttributeValue
		name    string
		tableID string
		advance time.Duration
		wantHit bool
	}{
		{name: "fresh", advance: ttl - time.Nanosecond, tableID: "t1", item: cacheItem("a"), wantHit: true},
		{name: "at ttl", advance: ttl, tableID: "t1", item: cacheItem("a")},
		{name: "other table incarnation", tableID: "t2", item: cacheItem("a")},
		{name: "negative entry", advance: ttl - time.Nanosecond, tableID: "t1", wantHit: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
			c := dataplane.NewItemCacheForTest(10, func() time.Time { return now })
			t.Cleanup(c.Close)

			c.Put("k", "t1", tt.item)
			now = now.Add(tt.advance)

			_, hit := c.Get("k", tt.tableID, ttl)
			assert.Equal(t, tt.wantHit, hit)

			if !hit {
				assert.Zero(t, c.Len(), "a stale entry is dropped on read")
			}
		})
	}
}

func TestItemCacheBounded(t *testing.T) {
	t.Parallel()

	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	c := dataplane.NewItemCacheForTest(3, func() time.Time { return now })
	t.Cleanup(c.Close)

	for i := range 3 {
		c.Put(strconv.Itoa(i), "t", cacheItem("v"))
	}

	_, hit := c.Get("0", "t", time.Hour) // refresh 0 so 1 is the least recently used
	require.True(t, hit)

	c.Put("3", "t", cacheItem("v"))
	assert.Equal(t, 3, c.Len())

	_, hit = c.Get("1", "t", time.Hour)
	assert.False(t, hit, "the least recently used entry is evicted")

	for _, k := range []string{"0", "2", "3"} {
		_, hit = c.Get(k, "t", time.Hour)
		assert.True(t, hit, k)
	}

	for i := range 100 {
		c.Put("x"+strconv.Itoa(i), "t", cacheItem("v"))
	}

	assert.Equal(t, 3, c.Len())
}
