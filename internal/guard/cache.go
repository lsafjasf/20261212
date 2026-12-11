package guard

import (
	"container/list"
	"sync"
	"sync/atomic"
)

const cacheEntryOverhead = int64(64)

type blockKey struct {
	fileID uint64
	block  int
}

type cacheEntry struct {
	key  blockKey
	data []byte
}

type cacheShard struct {
	mu      sync.Mutex
	used    int64
	limit   int64
	order   *list.List
	entries map[blockKey]*list.Element
}

type blockCache struct {
	shards []cacheShard
	hits   atomic.Uint64
	misses atomic.Uint64
}

func newBlockCache(size int64, shardCount int) *blockCache {
	if shardCount < 1 {
		shardCount = 1
	}
	cache := &blockCache{shards: make([]cacheShard, shardCount)}
	perShard := int64(0)
	if size > 0 {
		perShard = size / int64(shardCount)
	}
	for index := range cache.shards {
		cache.shards[index] = cacheShard{
			limit:   perShard,
			order:   list.New(),
			entries: make(map[blockKey]*list.Element),
		}
	}
	return cache
}

func (cache *blockCache) get(key blockKey) ([]byte, bool) {
	if len(cache.shards) == 0 {
		cache.misses.Add(1)
		return nil, false
	}
	shard := &cache.shards[int(key.fileID%uint64(len(cache.shards)))]
	shard.mu.Lock()
	element, ok := shard.entries[key]
	if !ok {
		shard.mu.Unlock()
		cache.misses.Add(1)
		return nil, false
	}
	shard.order.MoveToFront(element)
	data := element.Value.(*cacheEntry).data
	shard.mu.Unlock()
	cache.hits.Add(1)
	return data, true
}

func (cache *blockCache) put(key blockKey, data []byte) {
	if len(cache.shards) == 0 {
		return
	}
	cost := int64(len(data)) + cacheEntryOverhead
	shard := &cache.shards[int(key.fileID%uint64(len(cache.shards)))]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.limit <= 0 || cost > shard.limit {
		return
	}
	if element, ok := shard.entries[key]; ok {
		entry := element.Value.(*cacheEntry)
		shard.used += int64(len(data)) - int64(len(entry.data))
		entry.data = data
		shard.order.MoveToFront(element)
	} else {
		element := shard.order.PushFront(&cacheEntry{key: key, data: data})
		shard.entries[key] = element
		shard.used += cost
	}
	for shard.used > shard.limit {
		element := shard.order.Back()
		if element == nil {
			break
		}
		entry := element.Value.(*cacheEntry)
		shard.order.Remove(element)
		delete(shard.entries, entry.key)
		shard.used -= int64(len(entry.data)) + cacheEntryOverhead
	}
}

func (cache *blockCache) residentBytes() int64 {
	var total int64
	for index := range cache.shards {
		shard := &cache.shards[index]
		shard.mu.Lock()
		total += shard.used
		shard.mu.Unlock()
	}
	return total
}
