package routing

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

const (
	tokenVersion = 1
	tokenPrefix  = "v1"
	maxTokenSize = 8192
)

// TokenClaims carry the authoritative tenant identity. The routing layer
// compares these claims with the tenant selected by the listener before any
// session state is read or created.
type TokenClaims struct {
	Version     int         `json:"v"`
	TenantID    TenantID    `json:"tenant_id"`
	PrincipalID PrincipalID `json:"principal_id"`
	SessionID   SessionID   `json:"session_id"`
	IssuedAt    int64       `json:"iat"`
	ExpiresAt   int64       `json:"exp"`
}

type TokenCodec struct {
	key   []byte
	clock func() time.Time
}

func NewTokenCodec(secret []byte) (*TokenCodec, error) {
	if len(secret) < 32 {
		return nil, fmt.Errorf("%w: signing secret must be at least 32 bytes", ErrInvalidToken)
	}
	return &TokenCodec{
		key:   append([]byte(nil), secret...),
		clock: time.Now,
	}, nil
}

func (c *TokenCodec) Sign(claims TokenClaims) (string, error) {
	if claims.Version == 0 {
		claims.Version = tokenVersion
	}
	if claims.Version != tokenVersion {
		return "", fmt.Errorf("%w: unsupported version", ErrInvalidToken)
	}
	if err := validateTenant(claims.TenantID); err != nil {
		return "", err
	}
	if err := validatePrincipal(claims.PrincipalID); err != nil {
		return "", err
	}
	if err := validateSession(claims.SessionID); err != nil {
		return "", err
	}
	if claims.IssuedAt == 0 {
		claims.IssuedAt = c.clock().Unix()
	}
	if claims.ExpiresAt <= claims.IssuedAt {
		return "", fmt.Errorf("%w: exp must be after iat", ErrInvalidToken)
	}

	payload, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	body := tokenPrefix + "." + base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, c.key)
	_, _ = io.WriteString(mac, body)
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return body + "." + signature, nil
}

func (c *TokenCodec) Verify(token string) (TokenClaims, error) {
	var claims TokenClaims
	if token == "" || len(token) > maxTokenSize {
		return claims, ErrInvalidToken
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != tokenPrefix || parts[1] == "" || parts[2] == "" {
		return claims, ErrInvalidToken
	}

	body := parts[0] + "." + parts[1]
	mac := hmac.New(sha256.New, c.key)
	_, _ = io.WriteString(mac, body)
	expected := mac.Sum(nil)
	got, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || subtle.ConstantTimeCompare(expected, got) != 1 {
		return claims, ErrInvalidToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return claims, ErrInvalidToken
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&claims); err != nil {
		return TokenClaims{}, ErrInvalidToken
	}
	if err := ensureEOF(decoder); err != nil {
		return TokenClaims{}, ErrInvalidToken
	}
	if claims.Version != tokenVersion {
		return TokenClaims{}, ErrInvalidToken
	}
	if err := validateTenant(claims.TenantID); err != nil {
		return TokenClaims{}, ErrInvalidToken
	}
	if err := validatePrincipal(claims.PrincipalID); err != nil {
		return TokenClaims{}, ErrInvalidToken
	}
	if err := validateSession(claims.SessionID); err != nil {
		return TokenClaims{}, ErrInvalidToken
	}
	now := c.clock().Unix()
	if claims.ExpiresAt <= now {
		return TokenClaims{}, ErrTokenExpired
	}
	if claims.IssuedAt > now+60 {
		return TokenClaims{}, ErrInvalidToken
	}
	return claims, nil
}

func ensureEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("trailing JSON value")
		}
		return err
	}
	return nil
}
