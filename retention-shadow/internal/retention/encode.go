package retention

import "encoding/binary"

// All canonical encodings use fixed-width big-endian fields with no length
// prefixes for fixed-size records. Fixed layouts let every stage hash the
// exact same bytes while streaming, and make cross-language verification
// straightforward.

// EncodeMessage appends the canonical 21-byte encoding of a message to dst.
// The bytes feed the source digest, proving the input stream was identical
// between shadow, verify and apply.
func EncodeMessage(dst []byte, m Message) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(m.Sequence))
	dst = binary.BigEndian.AppendUint32(dst, m.TenantID)
	dst = binary.BigEndian.AppendUint64(dst, uint64(m.TimestampUnixNano))
	if m.LegalHold {
		dst = append(dst, 1)
	} else {
		dst = append(dst, 0)
	}
	return dst
}

// EncodeDecision appends the canonical 9-byte encoding of a decision to dst.
// The bytes feed the decision digest, proving every stage produced the same
// per-message outcome.
func EncodeDecision(dst []byte, d Decision) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(d.Sequence))
	dst = append(dst, byte(d.Reason))
	return dst
}

// CanonicalPolicy returns the stable byte representation of a policy. The
// protection predicate parameters (modulus 1000, threshold 16) are baked in
// so a code change to the predicate also changes the policy hash.
func CanonicalPolicy(p *Policy) []byte {
	buf := make([]byte, 0, len(p.Version)+24)
	buf = append(buf, []byte(p.Version)...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(p.TTLSeconds))
	buf = binary.BigEndian.AppendUint32(buf, 1000)
	buf = binary.BigEndian.AppendUint32(buf, 16)
	return buf
}
