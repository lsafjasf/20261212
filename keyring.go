// Package authcache provides generation-aware authentication token signing,
// verification, and a bounded verification cache.
package authcache

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Generation identifies one signing-key generation. Generations must increase
// monotonically so an operator cannot accidentally reactivate retired key
// material.
type Generation uint64

// SigningKey is one generation of HMAC signing material. Secret must contain at
// least 32 bytes. The key ring copies Secret; callers may reuse the slice.
type SigningKey struct {
	Generation Generation
	Secret     []byte
}

var (
	ErrInvalidKey         = errors.New("authcache: invalid signing key")
	ErrInvalidCacheConfig = errors.New("authcache: invalid cache configuration")
	ErrInvalidGrace       = errors.New("authcache: invalid grace period")
	ErrGenerationConflict = errors.New("authcache: generation already exists")
	ErrUnknownGeneration  = errors.New("authcache: unknown generation")
	ErrGenerationExpired  = errors.New("authcache: generation grace period expired")
)

const minimumSecretBytes = 32

type keyState struct {
	secret      []byte
	acceptUntil int64 // Unix nanoseconds; zero means currently active.
}

type keySnapshot struct {
	active Generation
	keys   map[Generation]keyState
}

// KeyRing owns all currently acceptable key generations. Readers use an
// immutable snapshot, so verification never waits for a rotation.
type KeyRing struct {
	mu    sync.Mutex
	snap  atomic.Pointer[keySnapshot]
	clock func() time.Time
}

// NewKeyRing creates a key ring with one active generation.
func NewKeyRing(initial SigningKey) (*KeyRing, error) {
	return newKeyRing(initial, time.Now)
}

func newKeyRing(initial SigningKey, clock func() time.Time) (*KeyRing, error) {
	if err := validateSigningKey(initial); err != nil {
		return nil, err
	}
	ring := &KeyRing{clock: clock}
	ring.snap.Store(&keySnapshot{
		active: initial.Generation,
		keys: map[Generation]keyState{
			initial.Generation: {secret: cloneBytes(initial.Secret)},
		},
	})
	return ring, nil
}

// Active returns the generation used for all newly issued tokens.
func (r *KeyRing) Active() Generation {
	return r.snap.Load().active
}

// Rotate installs next as the only generation used to sign new tokens. The
// previously active generation remains acceptable until now+grace. Older
// retiring generations keep their original deadline; a rotation never extends
// the life of already-retired key material.
func (r *KeyRing) Rotate(next SigningKey, grace time.Duration) error {
	if grace < 0 {
		return fmt.Errorf("%w: grace must not be negative", ErrInvalidGrace)
	}
	if err := validateSigningKey(next); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	current := r.snap.Load()
	if next.Generation <= current.active {
		return fmt.Errorf("%w: %d must be greater than active generation %d",
			ErrGenerationConflict, next.Generation, current.active)
	}
	if _, exists := current.keys[next.Generation]; exists {
		return fmt.Errorf("%w: %d", ErrGenerationConflict, next.Generation)
	}

	now := r.clock().UnixNano()
	keys := make(map[Generation]keyState, len(current.keys)+1)
	for generation, state := range current.keys {
		if generation == current.active {
			if grace > 0 {
				state.acceptUntil = now + int64(grace)
				keys[generation] = state
			}
			continue
		}
		if state.acceptUntil > now {
			keys[generation] = state
		}
	}
	keys[next.Generation] = keyState{secret: cloneBytes(next.Secret)}

	r.snap.Store(&keySnapshot{active: next.Generation, keys: keys})
	return nil
}

// Accepts reports whether generation is active or still inside its grace
// window. The verification cache calls this on every hit so a cached entry can
// never outlive its key generation.
func (r *KeyRing) Accepts(generation Generation) bool {
	snapshot := r.snap.Load()
	state, ok := snapshot.keys[generation]
	if !ok {
		return false
	}
	if generation == snapshot.active {
		return true
	}
	return state.acceptUntil > r.clock().UnixNano()
}

// GraceDeadline returns the time at which a retiring generation stops being
// acceptable. The boolean is false for the active or unknown generation.
func (r *KeyRing) GraceDeadline(generation Generation) (time.Time, bool) {
	snapshot := r.snap.Load()
	state, ok := snapshot.keys[generation]
	if !ok || generation == snapshot.active || state.acceptUntil == 0 {
		return time.Time{}, false
	}
	return time.Unix(0, state.acceptUntil), true
}

// PruneExpired removes retired generations whose grace deadline has passed.
// The active generation is always retained. Run it after the latest grace
// deadline so old key material is no longer reachable from new snapshots.
func (r *KeyRing) PruneExpired() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	current := r.snap.Load()
	now := r.clock().UnixNano()
	keys := make(map[Generation]keyState, len(current.keys))
	removed := 0
	for generation, state := range current.keys {
		if generation == current.active || state.acceptUntil > now {
			keys[generation] = state
			continue
		}
		removed++
	}
	if removed > 0 {
		r.snap.Store(&keySnapshot{active: current.active, keys: keys})
	}
	return removed
}

func validateSigningKey(key SigningKey) error {
	if len(key.Secret) < minimumSecretBytes {
		return fmt.Errorf("%w: secret must contain at least %d bytes",
			ErrInvalidKey, minimumSecretBytes)
	}
	return nil
}

func cloneBytes(src []byte) []byte {
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}
