package oci

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

const sha256Prefix = "sha256:"

var ErrInvalidDigest = errors.New("invalid sha256 digest")

type Digest string

func ParseDigest(value string) (Digest, error) {
	if !strings.HasPrefix(value, sha256Prefix) {
		return "", fmt.Errorf("%w: missing sha256 prefix", ErrInvalidDigest)
	}
	hexPart := strings.TrimPrefix(value, sha256Prefix)
	if len(hexPart) != sha256.Size*2 {
		return "", fmt.Errorf("%w: want 64 hex characters", ErrInvalidDigest)
	}
	if hexPart != strings.ToLower(hexPart) {
		return "", fmt.Errorf("%w: must be lowercase", ErrInvalidDigest)
	}
	if _, err := hex.DecodeString(hexPart); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidDigest, err)
	}
	return Digest(value), nil
}

func DigestBytes(data []byte) Digest {
	sum := sha256.Sum256(data)
	return Digest(sha256Prefix + hex.EncodeToString(sum[:]))
}

func DigestReader(data []byte) Digest {
	sum := sha256.Sum256(data)
	return Digest(sha256Prefix + hex.EncodeToString(sum[:]))
}

func (d Digest) Validate() error {
	_, err := ParseDigest(string(d))
	return err
}

func (d Digest) Hex() string {
	return strings.TrimPrefix(string(d), sha256Prefix)
}

func (d Digest) String() string {
	return string(d)
}
