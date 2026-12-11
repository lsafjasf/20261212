package authcache

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrMalformedToken = errors.New("authcache: malformed token")
	ErrInvalidToken   = errors.New("authcache: invalid token signature")
	ErrTokenExpired   = errors.New("authcache: token expired")
	ErrInvalidSubject = errors.New("authcache: invalid subject")
	ErrInvalidTTL     = errors.New("authcache: invalid token ttl")
)

const (
	tokenVersion = "v1"
	maxTokenSize = 4096
	maxSubject   = 512
	nonceBytes   = 16
	maxClockSkew = time.Minute
)

// Claims is the authenticated identity carried by a token. Generation is part
// of the signed payload; it is never inferred from the currently active key.
type Claims struct {
	Subject    string
	Generation Generation
	IssuedAt   time.Time
	ExpiresAt  time.Time
	Nonce      string
}

type parsedToken struct {
	generation   Generation
	issuedAt     int64
	expiresAt    int64
	subject      string
	nonce        string
	signingInput string
	signature    []byte
}

// Sign issues a token with the currently active generation. A token is never
// signed with a retiring generation.
func (r *KeyRing) Sign(subject string, ttl time.Duration) (string, error) {
	if subject == "" || len(subject) > maxSubject || !utf8.ValidString(subject) {
		return "", ErrInvalidSubject
	}
	if ttl <= 0 {
		return "", fmt.Errorf("%w: ttl must be positive", ErrInvalidTTL)
	}

	snapshot := r.snap.Load()
	state := snapshot.keys[snapshot.active]
	now := r.clock()
	issuedAt := now.UnixMilli()
	expiresAt := now.Add(ttl).UnixMilli()
	if expiresAt <= issuedAt {
		return "", fmt.Errorf("%w: ttl is below one millisecond", ErrInvalidTTL)
	}

	nonce := make([]byte, nonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("authcache: read nonce: %w", err)
	}
	encoding := base64.RawURLEncoding
	signingInput := strings.Join([]string{
		tokenVersion,
		strconv.FormatUint(uint64(snapshot.active), 10),
		strconv.FormatInt(issuedAt, 10),
		strconv.FormatInt(expiresAt, 10),
		encoding.EncodeToString([]byte(subject)),
		encoding.EncodeToString(nonce),
	}, ".")
	signature := sign(signingInput, state.secret)
	return signingInput + "." + encoding.EncodeToString(signature), nil
}

// Verify checks the token format, generation, signature, and expiry. It
// accepts the active and unexpired retiring generations only.
func (r *KeyRing) Verify(raw string) (Claims, error) {
	parsed, err := parseToken(raw)
	if err != nil {
		return Claims{}, err
	}
	return r.verifyParsed(parsed, r.clock().UnixNano())
}

func (r *KeyRing) verifyParsed(parsed parsedToken, nowNanos int64) (Claims, error) {
	snapshot := r.snap.Load()
	state, ok := snapshot.keys[parsed.generation]
	if !ok {
		return Claims{}, ErrUnknownGeneration
	}
	if parsed.generation != snapshot.active && state.acceptUntil <= nowNanos {
		return Claims{}, ErrGenerationExpired
	}

	expected := sign(parsed.signingInput, state.secret)
	if subtle.ConstantTimeCompare(expected, parsed.signature) != 1 {
		return Claims{}, ErrInvalidToken
	}

	nowMillis := time.Unix(0, nowNanos).UnixMilli()
	if parsed.expiresAt <= nowMillis {
		return Claims{}, ErrTokenExpired
	}
	if parsed.issuedAt > nowMillis+maxClockSkew.Milliseconds() {
		return Claims{}, fmt.Errorf("%w: issued in the future", ErrMalformedToken)
	}

	return Claims{
		Subject:    parsed.subject,
		Generation: parsed.generation,
		IssuedAt:   time.UnixMilli(parsed.issuedAt),
		ExpiresAt:  time.UnixMilli(parsed.expiresAt),
		Nonce:      parsed.nonce,
	}, nil
}

func parseToken(raw string) (parsedToken, error) {
	if len(raw) == 0 || len(raw) > maxTokenSize {
		return parsedToken{}, ErrMalformedToken
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 7 || parts[0] != tokenVersion {
		return parsedToken{}, ErrMalformedToken
	}

	generation, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return parsedToken{}, ErrMalformedToken
	}
	issuedAt, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || issuedAt <= 0 {
		return parsedToken{}, ErrMalformedToken
	}
	expiresAt, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || expiresAt <= issuedAt {
		return parsedToken{}, ErrMalformedToken
	}

	encoding := base64.RawURLEncoding
	subject, err := encoding.DecodeString(parts[4])
	if err != nil || len(subject) == 0 || len(subject) > maxSubject ||
		!utf8.Valid(subject) {
		return parsedToken{}, ErrMalformedToken
	}
	nonce, err := encoding.DecodeString(parts[5])
	if err != nil || len(nonce) != nonceBytes {
		return parsedToken{}, ErrMalformedToken
	}
	signature, err := encoding.DecodeString(parts[6])
	if err != nil || len(signature) != sha256.Size {
		return parsedToken{}, ErrMalformedToken
	}

	return parsedToken{
		generation:   Generation(generation),
		issuedAt:     issuedAt,
		expiresAt:    expiresAt,
		subject:      string(subject),
		nonce:        parts[5],
		signingInput: raw[:len(raw)-len(parts[6])-1],
		signature:    signature,
	}, nil
}

func sign(input string, secret []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(input))
	return mac.Sum(nil)
}
