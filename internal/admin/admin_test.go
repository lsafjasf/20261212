package admin

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"uid4/netd/internal/bufpool"
	"uid4/netd/internal/server"
)

func TestTierSwitchEndpoint(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := server.DefaultConfig()
	srv := server.New(cfg)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	h := httptest.NewServer(Handler(srv))
	defer h.Close()

	resp, err := http.Post(h.URL+"/tier", "application/json",
		strings.NewReader(`{"tier":"small"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body["tier"] != bufpool.TierSmall {
		t.Fatalf("tier=%q", body["tier"])
	}

	resp2, err := http.Post(h.URL+"/tier", "application/json",
		strings.NewReader(`{"tier":"bogus"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("bogus tier status=%d want 400", resp2.StatusCode)
	}

	metricsResp, err := http.Get(h.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status=%d", metricsResp.StatusCode)
	}
}
