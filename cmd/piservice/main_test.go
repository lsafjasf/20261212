package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lsafjasf/20261212/scheduler"
)

func TestAPIUpdatesScopeAndSubmitsJob(t *testing.T) {
	engine := scheduler.New(scheduler.Config{Workers: 2})
	engine.Start(context.Background())
	defer engine.Close()

	server := httptest.NewServer(&apiServer{engine: engine})
	defer server.Close()

	response := doJSON(t, http.MethodPut, server.URL+"/v1/inheritance", []byte(`{"scope":"all"}`))
	if response.StatusCode != http.StatusOK {
		t.Fatalf("set scope status = %d", response.StatusCode)
	}
	response.Body.Close()

	response = doJSON(t, http.MethodPost, server.URL+"/v1/jobs", []byte(`{
		"id":"api-job",
		"priority":"low",
		"steps":[{"lock":"hot","release":true,"work_ms":1}]
	}`))
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("submit status = %d", response.StatusCode)
	}
	response.Body.Close()

	response = doJSON(t, http.MethodPost, server.URL+"/v1/jobs", []byte(`{
		"id":"api-job",
		"priority":"low",
		"steps":[{"work_ms":1}]
	}`))
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate submit status = %d, want 409", response.StatusCode)
	}
	response.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		metrics, err := engine.Snapshot(context.Background())
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		if metrics.CompletedJobs == 1 {
			if metrics.Scope != scheduler.ScopeAll {
				t.Fatalf("scope = %s, want all", metrics.Scope)
			}
			if metrics.DuplicateSubmissions != 1 {
				t.Fatalf("duplicate submissions = %d, want 1", metrics.DuplicateSubmissions)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("job did not complete")
}

func TestAPIRejectsMalformedScopeAndJob(t *testing.T) {
	engine := scheduler.New(scheduler.Config{})
	engine.Start(context.Background())
	defer engine.Close()
	server := httptest.NewServer(&apiServer{engine: engine})
	defer server.Close()

	response := doJSON(t, http.MethodPut, server.URL+"/v1/inheritance", []byte(`{"scope":"sometimes"}`))
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed scope status = %d, want 400", response.StatusCode)
	}
	response.Body.Close()

	response = doJSON(t, http.MethodPost, server.URL+"/v1/jobs", []byte(`{
		"id":"bad-job",
		"priority":"high",
		"steps":[{"lock":"hot","work_ms":-1}]
	}`))
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed job status = %d, want 400", response.StatusCode)
	}
	response.Body.Close()
}

func doJSON(t *testing.T, method, url string, body []byte) *http.Response {
	t.Helper()
	request, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	return response
}

func decodeResponse(t *testing.T, response *http.Response, target any) {
	t.Helper()
	defer response.Body.Close()
	if err := json.NewDecoder(response.Body).Decode(target); err != nil {
		t.Fatalf("decode response: %v", err)
	}
}
