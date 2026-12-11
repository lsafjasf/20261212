package routing

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"
)

type sessionKey [16]byte
type identityTag [16]byte

// sessionBinding is deliberately fixed-size. At one million active sessions
// this keeps the added routing state well below the 256 MB budget.
type sessionBinding struct {
	tenantTag    identityTag
	principalTag identityTag
	expiresAt    int64
	epoch        uint64
	domain       uint32
}

type registryShard struct {
	mu      sync.RWMutex
	entries map[sessionKey]sessionBinding
}

type SessionRegistry struct {
	shards []registryShard
	mask   uint64
	ttl    time.Duration
	clock  func() time.Time
}

func NewSessionRegistry(shardCount int, ttl time.Duration) *SessionRegistry {
	if shardCount < 1 {
		shardCount = 1
	}
	if shardCount&(shardCount-1) != 0 {
		panic("routing: shard count must be a power of two")
	}
	if ttl <= 0 {
		panic("routing: session TTL must be positive")
	}
	shards := make([]registryShard, shardCount)
	for i := range shards {
		shards[i].entries = make(map[sessionKey]sessionBinding)
	}
	return &SessionRegistry{
		shards: shards,
		mask:   uint64(shardCount - 1),
		ttl:    ttl,
		clock:  time.Now,
	}
}

func (r *SessionRegistry) shardFor(key sessionKey) *registryShard {
	index := binary.LittleEndian.Uint64(key[:8]) & r.mask
	return &r.shards[index]
}

func (r *SessionRegistry) Get(key sessionKey) (sessionBinding, bool, bool) {
	shard := r.shardFor(key)
	now := r.clock().Unix()
	shard.mu.RLock()
	binding, ok := shard.entries[key]
	shard.mu.RUnlock()
	if !ok {
		return sessionBinding{}, false, false
	}
	if binding.expiresAt <= now {
		return sessionBinding{}, false, true
	}
	return binding, true, false
}

// BindIfAbsent creates a session binding or returns the existing binding.
// A concurrent request for the same tenant-scoped key can never replace the
// winner's tenant/principal tags.
func (r *SessionRegistry) BindIfAbsent(
	key sessionKey,
	tenant identityTag,
	principal identityTag,
	domain uint32,
	epoch uint64,
) (sessionBinding, bool, error) {
	shard := r.shardFor(key)
	now := r.clock()
	shard.mu.Lock()
	defer shard.mu.Unlock()

	existing, ok := shard.entries[key]
	if ok && existing.expiresAt > now.Unix() {
		if existing.tenantTag != tenant || existing.principalTag != principal {
			return sessionBinding{}, false, ErrIdentityMismatch
		}
		return existing, false, nil
	}
	binding := sessionBinding{
		tenantTag:    tenant,
		principalTag: principal,
		expiresAt:    now.Add(r.ttl).Unix(),
		epoch:        epoch,
		domain:       domain,
	}
	shard.entries[key] = binding
	return binding, true, nil
}

func (r *SessionRegistry) DeleteExpired(key sessionKey) {
	shard := r.shardFor(key)
	now := r.clock().Unix()
	shard.mu.Lock()
	if binding, ok := shard.entries[key]; ok && binding.expiresAt <= now {
		delete(shard.entries, key)
	}
	shard.mu.Unlock()
}

func (r *SessionRegistry) CountDomain(tenant identityTag, domain uint32) int {
	now := r.clock().Unix()
	var count int
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.RLock()
		for _, binding := range shard.entries {
			if binding.tenantTag == tenant && binding.domain == domain && binding.expiresAt > now {
				count++
			}
		}
		shard.mu.RUnlock()
	}
	return count
}

func (r *SessionRegistry) SweepExpired() int {
	now := r.clock().Unix()
	var removed int
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.Lock()
		for key, binding := range shard.entries {
			if binding.expiresAt <= now {
				delete(shard.entries, key)
				removed++
			}
		}
		shard.mu.Unlock()
	}
	return removed
}

type RehomeStats struct {
	Rehomed uint64
	Already uint64
	Expired uint64
}

// RehomeTenant scans only the registry's in-process shards. The scan is O(n)
// over active sessions but never touches an external dependency, so one
// million sessions stay far inside the ten-minute migration deadline.
func (r *SessionRegistry) RehomeTenant(
	ctx context.Context,
	tenant identityTag,
	source uint32,
	target uint32,
	targetEpoch uint64,
	workers int,
) (RehomeStats, error) {
	if workers < 1 {
		workers = 1
	}
	if workers > len(r.shards) {
		workers = len(r.shards)
	}
	jobs := make(chan int)
	var stats RehomeStats
	var rehomed, already, expired atomic.Uint64
	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for shardIndex := range jobs {
				r.rehomeShard(ctx, &r.shards[shardIndex], tenant, source, target, targetEpoch,
					&rehomed, &already, &expired)
			}
		}()
	}
	for i := range r.shards {
		select {
		case jobs <- i:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			stats.Rehomed = rehomed.Load()
			stats.Already = already.Load()
			stats.Expired = expired.Load()
			return stats, ctx.Err()
		}
	}
	close(jobs)
	wg.Wait()
	stats.Rehomed = rehomed.Load()
	stats.Already = already.Load()
	stats.Expired = expired.Load()
	return stats, ctx.Err()
}

func (r *SessionRegistry) rehomeShard(
	ctx context.Context,
	shard *registryShard,
	tenant identityTag,
	source uint32,
	target uint32,
	targetEpoch uint64,
	rehomed *atomic.Uint64,
	already *atomic.Uint64,
	expired *atomic.Uint64,
) {
	now := r.clock().Unix()
	shard.mu.Lock()
	defer shard.mu.Unlock()
	seen := 0
	for key, binding := range shard.entries {
		seen++
		if seen&4095 == 0 && ctx.Err() != nil {
			return
		}
		if binding.tenantTag != tenant {
			continue
		}
		if binding.expiresAt <= now {
			delete(shard.entries, key)
			expired.Add(1)
			continue
		}
		if binding.domain == target && binding.epoch >= targetEpoch {
			already.Add(1)
			continue
		}
		if binding.domain != source || binding.epoch >= targetEpoch {
			continue
		}
		binding.domain = target
		binding.epoch = targetEpoch
		shard.entries[key] = binding
		rehomed.Add(1)
	}
}

func scopedDigest(scope string, values ...string) [32]byte {
	var buf [1024]byte
	out := append(buf[:0], scope...)
	for _, value := range values {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(value)))
		out = append(out, size[:]...)
		out = append(out, value...)
	}
	return sha256.Sum256(out)
}

func tenantIdentityTag(tenant TenantID) identityTag {
	sum := scopedDigest("tenant-v1", string(tenant))
	var tag identityTag
	copy(tag[:], sum[:16])
	return tag
}

func principalIdentityTag(principal PrincipalID) identityTag {
	sum := scopedDigest("principal-v1", string(principal))
	var tag identityTag
	copy(tag[:], sum[:16])
	return tag
}

func makeSessionKey(tenant TenantID, session SessionID) sessionKey {
	sum := scopedDigest("session-key-v1", string(tenant), string(session))
	var key sessionKey
	copy(key[:], sum[:16])
	return key
}
