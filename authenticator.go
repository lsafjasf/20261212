package authcache

import (
	"crypto/sha256"
	"errors"
)

// Authenticator combines key verification with a generation-scoped cache.
type Authenticator struct {
	keys  *KeyRing
	cache *Cache
}

// NewAuthenticator binds a key ring to a bounded verification cache.
func NewAuthenticator(keys *KeyRing, cache *Cache) (*Authenticator, error) {
	if keys == nil {
		return nil, errors.New("authcache: key ring is required")
	}
	if cache == nil {
		return nil, errors.New("authcache: cache is required")
	}
	return &Authenticator{keys: keys, cache: cache}, nil
}

// Authenticate verifies a token or serves a previously verified result.
//
// The cache key contains both the token digest and its signed generation. A hit
// is returned only if the generation is still acceptable, and the cached claims
// must carry the same generation. Expired grace entries therefore cannot become
// a cross-generation identity.
func (a *Authenticator) Authenticate(raw string) (Claims, error) {
	parsed, err := parseToken(raw)
	if err != nil {
		return Claims{}, err
	}
	now := a.keys.clock().UnixNano()
	digest := sha256.Sum256([]byte(raw))

	if a.keys.Accepts(parsed.generation) {
		if claims, ok := a.cache.lookup(digest, parsed.generation); ok {
			// Close the race between Rotate and a cache hit: a generation that
			// expired or disappeared during Lookup must not be served.
			if claims.Generation == parsed.generation &&
				claims.ExpiresAt.UnixNano() > now &&
				a.keys.Accepts(parsed.generation) {
				return claims, nil
			}
		}
	}

	claims, err := a.keys.verifyParsed(parsed, now)
	if err != nil {
		return Claims{}, err
	}
	a.cache.store(digest, claims)
	return claims, nil
}

// KeyRing returns the authenticator's key ring.
func (a *Authenticator) KeyRing() *KeyRing { return a.keys }

// Cache returns the authenticator's verification cache.
func (a *Authenticator) Cache() *Cache { return a.cache }
