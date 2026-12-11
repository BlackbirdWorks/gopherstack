package dataplane

import (
	"container/list"
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/gopherstack/pkgs/lockmetrics"
)

// itemCacheMaxEntries bounds the cache; the least recently used entry is evicted past it.
const itemCacheMaxEntries = 10000

// ItemCacheConfig reports how long the item cache keeps an entry. Zero disables the cache.
type ItemCacheConfig interface {
	ItemCacheTTL() time.Duration
}

type cacheNode struct {
	filledAt time.Time
	item     map[string]types.AttributeValue // nil is a negative entry
	key      string
	tableID  string
}

// itemCache is an LRU of items by table and key; expiry is judged at read time against the current TTL.
type itemCache struct {
	mu      *lockmetrics.RWMutex
	now     func() time.Time
	entries map[string]*list.Element
	order   *list.List
	max     int
}

func newItemCache(limit int) *itemCache {
	return &itemCache{
		mu:      lockmetrics.New("dax.itemcache"),
		now:     time.Now,
		entries: make(map[string]*list.Element),
		order:   list.New(),
		max:     limit,
	}
}

func (c *itemCache) close() { c.mu.Close() }

func (c *itemCache) setClock(now func() time.Time) {
	c.mu.Lock("setClock")
	defer c.mu.Unlock()

	c.now = now
}

// get returns the entry for key when it is fresh and belongs to the same table incarnation.
func (c *itemCache) get(key, tableID string, ttl time.Duration) (map[string]types.AttributeValue, bool) {
	c.mu.Lock("get")
	defer c.mu.Unlock()

	el, ok := c.entries[key]
	if !ok {
		return nil, false
	}

	n, _ := el.Value.(*cacheNode)
	if n.tableID != tableID || c.now().Sub(n.filledAt) >= ttl {
		c.removeLocked(el)

		return nil, false
	}

	c.order.MoveToFront(el)

	return n.item, true
}

// put stores item (nil for a negative entry) and restarts its TTL.
func (c *itemCache) put(key, tableID string, item map[string]types.AttributeValue) {
	c.mu.Lock("put")
	defer c.mu.Unlock()

	n := &cacheNode{key: key, tableID: tableID, item: item, filledAt: c.now()}

	if el, ok := c.entries[key]; ok {
		el.Value = n
		c.order.MoveToFront(el)

		return
	}

	c.entries[key] = c.order.PushFront(n)

	for c.order.Len() > c.max {
		c.removeLocked(c.order.Back())
	}
}

func (c *itemCache) delete(key string) {
	c.mu.Lock("delete")
	defer c.mu.Unlock()

	if el, ok := c.entries[key]; ok {
		c.removeLocked(el)
	}
}

func (c *itemCache) clear() {
	c.mu.Lock("clear")
	defer c.mu.Unlock()

	if len(c.entries) == 0 {
		return
	}

	c.entries = make(map[string]*list.Element)
	c.order.Init()
}

func (c *itemCache) len() int {
	c.mu.RLock("len")
	defer c.mu.RUnlock()

	return len(c.entries)
}

func (c *itemCache) removeLocked(el *list.Element) {
	n, _ := el.Value.(*cacheNode)
	delete(c.entries, n.key)
	c.order.Remove(el)
}

// SetClock replaces the cache's time source; tests use it to advance TTLs deterministically.
func (s *Server) SetClock(now func() time.Time) { s.itemCache.setClock(now) }

// cacheTTL is the active item-cache TTL; zero (and a purged cache) when the cache is off.
func (s *Server) cacheTTL() time.Duration {
	if s.ttl == nil {
		return 0
	}

	ttl := s.ttl.ItemCacheTTL()
	if ttl <= 0 {
		s.itemCache.clear()

		return 0
	}

	return ttl
}

// keyOf extracts the primary key attributes of item.
func keyOf(item map[string]types.AttributeValue, ks keySchema) map[string]types.AttributeValue {
	key := make(map[string]types.AttributeValue, len(ks))

	for name := range ks.keyNames() {
		if v, ok := item[name]; ok {
			key[name] = v
		}
	}

	return key
}

// cachePut writes item through to the cache after a successful DAX write.
func (s *Server) cachePut(table, tableID string, ks keySchema, item map[string]types.AttributeValue) {
	if s.cacheTTL() > 0 {
		s.itemCache.put(s.cacheKey(table, keyOf(item, ks)), tableID, item)
	}
}

// cacheDeleted records a negative entry after a successful DAX delete.
func (s *Server) cacheDeleted(table, tableID string, key map[string]types.AttributeValue) {
	if s.cacheTTL() > 0 {
		s.itemCache.put(s.cacheKey(table, key), tableID, nil)
	}
}

// cacheRefresh re-reads key after an UpdateItem or transactional update, whose result does not carry the full item.
func (s *Server) cacheRefresh(ctx context.Context, table, tableID string, key map[string]types.AttributeValue) {
	if s.cacheTTL() <= 0 {
		return
	}

	ckey := s.cacheKey(table, key)

	out, err := s.raw.GetItem(ctx, &awsddb.GetItemInput{TableName: &table, Key: key, ConsistentRead: aws.Bool(true)})
	if err != nil {
		s.itemCache.delete(ckey)

		return
	}

	s.itemCache.put(ckey, tableID, nonEmptyItem(out.Item))
}
