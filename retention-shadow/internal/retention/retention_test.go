package retention

import (
	"testing"

	"retention-shadow/internal/digest"
)

func TestEvaluatePrecedence(t *testing.T) {
	policy := NewPolicy("p", 100)
	wm := int64(200) * 1_000_000_000
	expiredTS := int64(0)

	cases := []struct {
		name string
		msg  Message
		want Reason
		del  bool
	}{
		{"legal hold wins over expiry", Message{Sequence: 1, TenantID: 5, TimestampUnixNano: expiredTS, LegalHold: true}, ReasonLegalHold, false},
		{"protected tenant wins over expiry", Message{Sequence: 2, TenantID: 7, TimestampUnixNano: expiredTS}, ReasonProtectedTenant, false},
		{"expired normal tenant deletes", Message{Sequence: 3, TenantID: 500, TimestampUnixNano: expiredTS}, ReasonTTLExpired, true},
		{"fresh normal tenant keeps", Message{Sequence: 4, TenantID: 500, TimestampUnixNano: wm - 10}, ReasonWithinRetention, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := policy.Evaluate(tc.msg, wm)
			if got.Reason != tc.want || got.Delete() != tc.del {
				t.Fatalf("got reason=%v delete=%v, want %v/%v", got.Reason, got.Delete(), tc.want, tc.del)
			}
		})
	}
}

func TestCanonicalEncodingsAreStable(t *testing.T) {
	m := Message{Sequence: 42, TenantID: 7, TimestampUnixNano: 123, LegalHold: true}
	got := EncodeMessage(nil, m)
	if len(got) != 21 {
		t.Fatalf("message encoding length=%d want 21", len(got))
	}
	d := Decision{Sequence: 42, Reason: ReasonTTLExpired}
	if len(EncodeDecision(nil, d)) != 9 {
		t.Fatal("decision encoding must be 9 bytes")
	}
	p1 := NewPolicy("p", 100)
	p2 := NewPolicy("p", 100)
	if digest.Of(CanonicalPolicy(p1)) != digest.Of(CanonicalPolicy(p2)) {
		t.Fatal("identical policies must hash identically")
	}
	p3 := NewPolicy("p", 101)
	if digest.Of(CanonicalPolicy(p1)) == digest.Of(CanonicalPolicy(p3)) {
		t.Fatal("different TTLs must hash differently")
	}
}
