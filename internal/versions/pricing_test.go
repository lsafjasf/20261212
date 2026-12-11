package versions

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPricingContractIsStableAcrossVersions(t *testing.T) {
	v1 := NewPricing(PricingOptions{ID: "v1", VersionHeader: true})
	v2 := NewPricing(PricingOptions{ID: "v2", VersionHeader: true})
	request := func() *http.Request {
		return httptest.NewRequest(http.MethodPost, "/v1/pricing",
			strings.NewReader(`{"sku":"pro","quantity":3,"coupon":"SAVE10"}`))
	}
	r1 := httptest.NewRecorder()
	r2 := httptest.NewRecorder()
	v1.Handler.ServeHTTP(r1, request())
	v2.Handler.ServeHTTP(r2, request())

	if r1.Code != http.StatusOK || r2.Code != http.StatusOK {
		t.Fatalf("unexpected status: %d %d", r1.Code, r2.Code)
	}
	if r1.Body.String() != r2.Body.String() {
		t.Fatalf("response contract changed:\n%s\n%s", r1.Body.String(), r2.Body.String())
	}
	if r1.Header().Get("X-App-Version") != "v1" || r2.Header().Get("X-App-Version") != "v2" {
		t.Fatal("version headers are not independent")
	}
}

func TestPricingRejectsInvalidInputWithoutServerError(t *testing.T) {
	version := NewPricing(PricingOptions{ID: "v1"})
	cases := []struct {
		method string
		body   string
		status int
	}{
		{http.MethodGet, "", http.StatusMethodNotAllowed},
		{http.MethodPost, `{`, http.StatusBadRequest},
		{http.MethodPost, `{"sku":"missing","quantity":1}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		recorder := httptest.NewRecorder()
		version.Handler.ServeHTTP(recorder,
			httptest.NewRequest(tc.method, "/v1/pricing", strings.NewReader(tc.body)))
		if recorder.Code != tc.status {
			t.Fatalf("%s %q: got %d want %d", tc.method, tc.body, recorder.Code, tc.status)
		}
	}
}

func TestPricingCanInjectBusinessFailure(t *testing.T) {
	version := NewPricing(PricingOptions{ID: "v2", FailEvery: 1})
	recorder := httptest.NewRecorder()
	version.Handler.ServeHTTP(recorder,
		httptest.NewRequest(http.MethodPost, "/v1/pricing",
			strings.NewReader(`{"sku":"basic","quantity":1}`)))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("got status %d", recorder.Code)
	}
	if recorder.Header().Get("X-Business-Error") != "true" {
		t.Fatal("business error marker missing")
	}
}
