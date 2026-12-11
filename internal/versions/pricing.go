package versions

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"patchgate/internal/gate"
)

type PricingOptions struct {
	ID            string
	Revision      string
	FailEvery     uint64
	MismatchEvery uint64
	Delay         time.Duration
	VersionHeader bool
}

type pricingRequest struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
	Coupon   string `json:"coupon,omitempty"`
}

type pricingResponse struct {
	Currency      string `json:"currency"`
	SubtotalCents int    `json:"subtotal_cents"`
	DiscountCents int    `json:"discount_cents"`
	TotalCents    int    `json:"total_cents"`
}

func NewPricing(opts PricingOptions) *gate.Version {
	var sequence atomic.Uint64
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if opts.VersionHeader {
			w.Header().Set("X-App-Version", opts.ID)
		}
		if opts.Delay > 0 {
			select {
			case <-time.After(opts.Delay):
			case <-r.Context().Done():
				return
			}
		}
		n := sequence.Add(1)
		if opts.FailEvery > 0 && n%opts.FailEvery == 0 {
			w.Header().Set("X-Business-Error", "true")
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "temporary failure"})
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req pricingRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
			return
		}
		price, ok := basePrices[req.SKU]
		if !ok || req.Quantity < 1 || req.Quantity > 100 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid sku or quantity"})
			return
		}
		subtotal := price * req.Quantity
		discount := couponDiscount(req.Coupon, subtotal)
		total := subtotal - discount
		if opts.MismatchEvery > 0 && n%opts.MismatchEvery == 0 {
			total++
		}
		writeJSON(w, http.StatusOK, pricingResponse{
			Currency:      "CNY",
			SubtotalCents: subtotal,
			DiscountCents: discount,
			TotalCents:    total,
		})
	})
	return &gate.Version{ID: opts.ID, Revision: opts.Revision, Handler: handler}
}

var basePrices = map[string]int{
	"basic":      999,
	"pro":        2999,
	"enterprise": 9999,
}

func couponDiscount(coupon string, subtotal int) int {
	switch coupon {
	case "SAVE10":
		return subtotal / 10
	case "FIXED100":
		if subtotal >= 1000 {
			return 100
		}
	}
	return 0
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
