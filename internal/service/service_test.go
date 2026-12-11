package service

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"patchgate/internal/gate"
	"patchgate/internal/versions"
)

func TestAdminLifecycleAndHealth(t *testing.T) {
	stable := versions.NewPricing(versions.PricingOptions{ID: "v1"})
	candidate := versions.NewPricing(versions.PricingOptions{ID: "v2"})
	cfg := gate.DefaultConfig()
	cfg.SampleRate = 0.05
	cfg.Limits.MinSamples = 100
	cfg.EvalInterval = 10 * time.Millisecond
	cfg.CalibrationTick = 10 * time.Millisecond
	manager := gate.NewManager(stable, candidate, cfg)
	defer manager.Close()
	server := httptest.NewServer(New(manager, "").Handler())
	defer server.Close()

	if code, _ := get(t, server.URL+"/healthz"); code != http.StatusOK {
		t.Fatalf("health status %d", code)
	}
	if code, body := get(t, server.URL+"/admin/patch/status"); code != http.StatusOK {
		t.Fatalf("status code %d: %s", code, body)
	}
	if code, _ := post(t, server.URL+"/admin/patch/promote"); code != http.StatusConflict {
		t.Fatalf("premature promote should conflict, got %d", code)
	}
	if code, body := post(t, server.URL+"/admin/patch/accept"); code != http.StatusAccepted {
		t.Fatalf("accept code %d: %s", code, body)
	}
	if code, _ := post(t, server.URL+"/admin/patch/accept"); code != http.StatusConflict {
		t.Fatalf("duplicate accept should conflict, got %d", code)
	}

	code, body := post(t, server.URL+"/admin/patch/rollback")
	if code != http.StatusOK {
		t.Fatalf("rollback code %d: %s", code, body)
	}
	var status gate.Status
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatal(err)
	}
	if status.Phase != gate.PhaseRolledBack || !status.RollbackWithinSLA {
		t.Fatalf("unexpected rollback status: %+v", status)
	}
	if status.LastRollbackMS > 2000 {
		t.Fatalf("rollback took %.2fms", status.LastRollbackMS)
	}
}

func TestAdminToken(t *testing.T) {
	stable := versions.NewPricing(versions.PricingOptions{ID: "v1"})
	cfg := gate.DefaultConfig()
	manager := gate.NewManager(stable, nil, cfg)
	defer manager.Close()
	server := httptest.NewServer(New(manager, "secret").Handler())
	defer server.Close()

	if code, _ := get(t, server.URL+"/admin/patch/status"); code != http.StatusUnauthorized {
		t.Fatalf("missing token: got %d", code)
	}
	req, _ := http.NewRequest(http.MethodGet, server.URL+"/admin/patch/status", nil)
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid token: got %d", resp.StatusCode)
	}
}

func get(t *testing.T, url string) (int, []byte) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

func post(t *testing.T, url string) (int, []byte) {
	t.Helper()
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}
