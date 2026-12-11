package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/lsafjasf/20261212/internal/routing"
)

const testAdminToken = "test-admin-token-1234"

func testServer(t *testing.T) (*httptest.Server, *routing.Router, *routing.TokenCodec) {
	t.Helper()
	key := bytes.Repeat([]byte{0x22}, 32)
	router, err := routing.NewRouter(routing.RouterConfig{
		SigningKey:       key,
		DefaultDomain:    "old.example",
		SessionTTL:       time.Hour,
		ShardCount:       16,
		MigrationWorkers: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	tokens, err := routing.NewTokenCodec(key)
	if err != nil {
		t.Fatal(err)
	}
	api, err := New(router, testAdminToken)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(api.Handler())
	t.Cleanup(ts.Close)
	return ts, router, tokens
}

func signForTest(t *testing.T, codec *routing.TokenCodec, tenant, principal, session string) string {
	t.Helper()
	now := time.Now()
	token, err := codec.Sign(routing.TokenClaims{
		TenantID:    routing.TenantID(tenant),
		PrincipalID: routing.PrincipalID(principal),
		SessionID:   routing.SessionID(session),
		IssuedAt:    now.Unix(),
		ExpiresAt:   now.Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func doJSON(t *testing.T, method, url, tenant, admin string, body any) (*http.Response, map[string]any) {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(method, url, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	if tenant != "" {
		request.Header.Set("X-Tenant-ID", tenant)
	}
	if admin != "" {
		request.Header.Set("Authorization", "Bearer "+admin)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	var decoded map[string]any
	if response.ContentLength != 0 {
		_ = json.NewDecoder(response.Body).Decode(&decoded)
	}
	return response, decoded
}

func TestRouteAndMigrationOverHTTP(t *testing.T) {
	ts, _, codec := testServer(t)
	token := signForTest(t, codec, "tenant-a", "alice", "session-a")

	response, body := doJSON(t, http.MethodPost, ts.URL+"/v1/route", "tenant-a", "",
		map[string]string{"token": token})
	if response.StatusCode != http.StatusOK {
		t.Fatalf("route status = %d body=%v", response.StatusCode, body)
	}
	if body["auth_domain"] != "old.example" || body["session_state"] != "new" {
		t.Fatalf("unexpected route response: %v", body)
	}

	response, body = doJSON(t, http.MethodPost, ts.URL+"/admin/migrations", "", testAdminToken,
		map[string]string{
			"tenant_id":     "tenant-a",
			"source_domain": "old.example",
			"target_domain": "new.example",
		})
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("begin status = %d body=%v", response.StatusCode, body)
	}

	response, body = doJSON(t, http.MethodPost, ts.URL+"/admin/migrations/tenant-a/commit", "", testAdminToken,
		map[string]string{})
	if response.StatusCode != http.StatusOK {
		t.Fatalf("commit status = %d body=%v", response.StatusCode, body)
	}

	response, body = doJSON(t, http.MethodPost, ts.URL+"/admin/migrations/tenant-a/migrate", "", testAdminToken,
		map[string]int{"workers": 4})
	if response.StatusCode != http.StatusOK {
		t.Fatalf("migrate status = %d body=%v", response.StatusCode, body)
	}
	if !reflect.DeepEqual(body["rehomed"], float64(1)) {
		t.Fatalf("rehomed = %v, want 1", body["rehomed"])
	}

	response, body = doJSON(t, http.MethodPost, ts.URL+"/admin/migrations/tenant-a/complete", "", testAdminToken,
		map[string]string{})
	if response.StatusCode != http.StatusOK {
		t.Fatalf("complete status = %d body=%v", response.StatusCode, body)
	}
	if body["phase"] != "drained" {
		t.Fatalf("phase = %v, want drained", body["phase"])
	}
}

func TestAdminAuthentication(t *testing.T) {
	ts, _, _ := testServer(t)
	response, _ := doJSON(t, http.MethodPost, ts.URL+"/admin/migrations", "", "",
		map[string]string{})
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("admin status = %d, want 401", response.StatusCode)
	}
}

func TestRouteErrorMapping(t *testing.T) {
	ts, _, codec := testServer(t)
	token := signForTest(t, codec, "tenant-a", "alice", "session-a")
	response, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/route", "tenant-b", "",
		map[string]string{"token": token})
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant status = %d, want 403", response.StatusCode)
	}
}
