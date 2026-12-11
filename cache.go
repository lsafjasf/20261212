package authcache

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultCacheCapacity = 1 << 16
	defaultCacheTTL      = 5 * time.Minute
	defaultCacheShards   = 64
	cacheEntryFixedBytes = 128
)

// CacheConfig controls the bounded verification cache.
type CacheConfig struct {
	// Capacity is the maximum number of cached tokens. Zero uses 65536.
	Capacity int
	// TTL caps how long a verified result is cached. Zero uses five minutes.
	// Token and key-generation deadlines can only shorten an entry's life.
	TTL time.Duration
	// Shards must be a power of two. Zero uses 64.
	Shards int
	// Clock is injectable for deterministic expiry tests.
	Clock func() time.Time
}

// CacheStats is a point-in-time view of cache activity.
type CacheStats struct {
	Capacity  int
	Entries   int64
	Bytes     int64
	Hits      int64
	Misses    int64
	Evictions int64
	Expired   int64
}

type cacheKey struct {
	generation Generation
	digest     [sha256.Size]byte
}

type cacheEntry struct {
	claims    Claims
	expiresAt int64
	storedAt  int64
	size      int64
}

type cacheShard struct {
	mu       sync.Mutex
	entries  map[cacheKey]cacheEntry
	capacity int
}

// Cache is a sharded, fixed-capacity verification cache. It avoids linked-list
// LRU overhead by sampling a few entries when a shard needs to evict.
type Cache struct {
	shards []*cacheShard
	mask   uint64
	ttl    time.Duration
	clock  func() time.Time

	entries   atomic.Int64
	bytes     atomic.Int64
	hits      atomic.Int64
	misses    atomic.Int64
	evictions atomic.Int64
	expired   atomic.Int64
}

// NewCache constructs a bounded cache.
func NewCache(config CacheConfig) (*Cache, error) {
	if config.Capacity < 0 {
		return nil, fmt.Errorf("%w: capacity must not be negative", ErrInvalidCacheConfig)
	}
	if config.Capacity == 0 {
		config.Capacity = defaultCacheCapacity
	}
	if config.TTL < 0 {
		return nil, fmt.Errorf("%w: ttl must not be negative", ErrInvalidCacheConfig)
	}
	if config.TTL == 0 {
		config.TTL = defaultCacheTTL
	}
	if config.Shards == 0 {
		config.Shards = defaultCacheShards
	}
	if config.Shards <= 0 || config.Shards&(config.Shards-1) != 0 {
		return nil, fmt.Errorf("%w: shards must be a power of two", ErrInvalidCacheConfig)
	}
	if config.Clock == nil {
		config.Clock = time.Now
	}

	cache := &Cache{
		shards: make([]*cacheShard, config.Shards),
		mask:   uint64(config.Shards - 1),
		ttl:    config.TTL,
		clock:  config.Clock,
	}
	perShard := config.Capacity / config.Shards
	remainder := config.Capacity % config.Shards
	for i := range cache.shards {
		capacity := perShard
		if i < remainder {
			capacity++
		}
		cache.shards[i] = &cacheShard{
			entries:  make(map[cacheKey]cacheEntry, capacity),
			capacity: capacity,
		}
	}
	return cache, nil
}

// lookup returns a cached identity only when the exact token fingerprint and
// generation match and the cache entry has not expired.
func (c *Cache) lookup(digest [sha256.Size]byte, generation Generation) (Claims, bool) {
	now := c.clock().UnixNano()
	key := cacheKey{generation: generation, digest: digest}
	shard := c.shards[binary.LittleEndian.Uint64(digest[:8])&c.mask]

	shard.mu.Lock()
	entry, ok := shard.entries[key]
	if ok && entry.expiresAt > now {
		shard.mu.Unlock()
		c.hits.Add(1)
		return entry.claims, true
	}
	if ok {
		delete(shard.entries, key)
		c.entries.Add(-1)
		c.bytes.Add(-entry.size)
		c.expired.Add(1)
	}
	shard.mu.Unlock()
	c.misses.Add(1)
	return Claims{}, false
}

// store caches an already verified token. The entry expires at the earlier of
// the token deadline and the cache TTL. An Authenticator additionally checks
// its key generation on every hit, so this method cannot extend grace.
func (c *Cache) store(digest [sha256.Size]byte, claims Claims) {
	now := c.clock()
	expiresAt := now.Add(c.ttl)
	if claims.ExpiresAt.Before(expiresAt) {
		expiresAt = claims.ExpiresAt
	}
	if !expiresAt.After(now) {
		return
	}

	key := cacheKey{generation: claims.Generation, digest: digest}
	shard := c.shards[binary.LittleEndian.Uint64(digest[:8])&c.mask]
	size := int64(cacheEntryFixedBytes + len(claims.Subject) + len(claims.Nonce))
	entry := cacheEntry{
		claims:    claims,
		expiresAt: expiresAt.UnixNano(),
		storedAt:  now.UnixNano(),
		size:      size,
	}

	shard.mu.Lock()
	if previous, exists := shard.entries[key]; exists {
		c.bytes.Add(size - previous.size)
		shard.entries[key] = entry
		shard.mu.Unlock()
		return
	}
	if shard.capacity == 0 {
		shard.mu.Unlock()
		return
	}
	if len(shard.entries) >= shard.capacity {
		c.evictLocked(shard, now.UnixNano())
	}
	shard.entries[key] = entry
	c.entries.Add(1)
	c.bytes.Add(size)
	shard.mu.Unlock()
}

// PurgeGeneration removes every cache entry belonging to a generation. It is
// intended to run after that generation's grace deadline and periodically
// checks ctx so a large sweep can be cancelled.
func (c *Cache) PurgeGeneration(ctx context.Context, generation Generation) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	removed := 0
	for index, shard := range c.shards {
		if index%16 == 0 {
			select {
			case <-ctx.Done():
				return removed, ctx.Err()
			default:
			}
		}
		shard.mu.Lock()
		for key, entry := range shard.entries {
			if key.generation != generation {
				continue
			}
			delete(shard.entries, key)
			c.entries.Add(-1)
			c.bytes.Add(-entry.size)
			removed++
		}
		shard.mu.Unlock()
	}
	return removed, nil
}

// Stats returns current counters. Bytes is an estimate for the fixed entry
// fields and variable identity strings; map/shard overhead is not included.
func (c *Cache) Stats() CacheStats {
	capacity := 0
	for _, shard := range c.shards {
		capacity += shard.capacity
	}
	return CacheStats{
		Capacity:  capacity,
		Entries:   c.entries.Load(),
		Bytes:     c.bytes.Load(),
		Hits:      c.hits.Load(),
		Misses:    c.misses.Load(),
		Evictions: c.evictions.Load(),
		Expired:   c.expired.Load(),
	}
}

func (c *Cache) evictLocked(shard *cacheShard, now int64) {
	var oldestKey cacheKey
	var oldestAt int64
	oldestSet := false
	sampled := 0
	for key, entry := range shard.entries {
		if entry.expiresAt <= now {
			delete(shard.entries, key)
			c.entries.Add(-1)
			c.bytes.Add(-entry.size)
			c.expired.Add(1)
			return
		}
		if !oldestSet || entry.storedAt < oldestAt {
			oldestKey, oldestAt, oldestSet = key, entry.storedAt, true
		}
		sampled++
		if sampled == 8 {
			break
		}
	}
	if !oldestSet {
		return
	}
	entry := shard.entries[oldestKey]
	delete(shard.entries, oldestKey)
	c.entries.Add(-1)
	c.bytes.Add(-entry.size)
	c.evictions.Add(1)
}
