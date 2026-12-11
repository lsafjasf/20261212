package service

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lsafjasf/20261212/clock"
)

func newTestServer(t *testing.T, mode clock.Mode) (*httptest.Server, *clock.Scheduler) {
	t.Helper()
	cfg := clock.DefaultConfig()
	cfg.Mode = mode
	cfg.CoarseBucket = 120 * time.Millisecond
	cfg.BatchSLO = cfg.CoarseBucket
	scheduler, err := clock.New(cfg)
	if err != nil {
		t.Fatalf("clock.New: %v", err)
	}
	t.Cleanup(func() { _ = scheduler.Close() })
	server := httptest.NewServer(New(scheduler))
	t.Cleanup(server.Close)
	return server, scheduler
}

func requestJSON(t *testing.T, method, url string, body any, target any) int {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer resp.Body.Close()
	if target != nil {
		if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
			t.Fatalf("decode: %v", err)
		}
	}
	return resp.StatusCode
}

func TestModeCanBeSwitchedAtRuntime(t *testing.T) {
	server, _ := newTestServer(t, clock.ModeCoarse)

	status := requestJSON(t, http.MethodPut, server.URL+"/v1/mode", map[string]string{"mode": "precise"}, nil)
	if status != http.StatusOK {
		t.Fatalf("PUT /v1/mode status = %d", status)
	}
	var modeResponse map[string]string
	status = requestJSON(t, http.MethodGet, server.URL+"/v1/mode", nil, &modeResponse)
	if status != http.StatusOK || modeResponse["mode"] != "precise" {
		t.Fatalf("GET /v1/mode = %d %v", status, modeResponse)
	}
}

func TestSynchronousInteractiveWakeup(t *testing.T) {
	server, _ := newTestServer(t, clock.ModeCoarse)
	payload := map[string]any{
		"deadline": time.Now().Add(40 * time.Millisecond).UTC().Format(time.RFC3339Nano),
		"priority": "interactive",
		"wait":     true,
	}
	var response wakeupResponse
	status := requestJSON(t, http.MethodPost, server.URL+"/v1/wakeups", payload, &response)
	if status != http.StatusOK {
		t.Fatalf("POST /v1/wakeups status = %d", status)
	}
	if response.ID == 0 || response.Missed {
		t.Fatalf("unexpected response: %+v", response)
	}
	if response.LatenessMS < 0 || response.LatenessMS > 20 {
		t.Fatalf("lateness = %.3f ms, want <= 20ms", response.LatenessMS)
	}
}

func TestBatchScheduleAndStats(t *testing.T) {
	server, scheduler := newTestServer(t, clock.ModeCoarse)
	deadline := time.Now().Add(60 * time.Millisecond).UnixMilli()
	payload := batchPayload{Wakeups: []wakeupPayload{
		{DeadlineUnixMS: &deadline, Priority: clock.PriorityBatch},
		{DeadlineUnixMS: &deadline, Priority: clock.PriorityBatch},
		{DeadlineUnixMS: &deadline, Priority: clock.PriorityInteractive},
	}}
	var accepted map[string]any
	status := requestJSON(t, http.MethodPost, server.URL+"/v1/wakeups/batch", payload, &accepted)
	if status != http.StatusAccepted {
		t.Fatalf("POST batch status = %d", status)
	}

	time.Sleep(200 * time.Millisecond)
	var stats clock.Stats
	status = requestJSON(t, http.MethodGet, server.URL+"/v1/stats", nil, &stats)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/stats status = %d", status)
	}
	if stats.Scheduled != 3 || stats.Dispatched != 3 || stats.Pending != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if stats.InteractiveMissed != 0 {
		t.Fatalf("interactive missed = %d", stats.InteractiveMissed)
	}
	if got := scheduler.Stats().Dispatched; got != 3 {
		t.Fatalf("scheduler dispatched = %d, want 3", got)
	}
}
