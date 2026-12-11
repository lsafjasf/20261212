package repo

import (
	"crypto/sha256"
	"encoding/hex"
	"hash"
)

func newSHA256() hash.Hash {
	return sha256.New()
}

func hexString(sum []byte) string {
	return hex.EncodeToString(sum)
}
