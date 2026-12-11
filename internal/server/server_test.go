package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fdguard/internal/fdguard"
	"fdguard/internal/observe"
)

func fixedCount(count int) func() (int, error) {
	return func() (int, error) { return count, nil }
}

func newTestServer(t *testing.T, baseline int, highReserve int) (*Service, *fdguard.Governor, *observe.Metrics, string) {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "payload.txt"), []byte("hello fdguard"), 0o600); err != nil {
		t.Fatal(err)
	}
	metrics := observe.New()
	governor, err := fdguard.New(fdguard.Options{
		BaselineFDs:      baseline,
		MaxRatio:         1.2,
		HighReserve:      highReserve,
		LowPriorityWait:  30 * time.Millisecond,
		HighPriorityWait: time.Second,
		FDCount:          fixedCount(baseline),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(governor.Close)
	service, err := New(Config{FileRoot: root, Governor: governor, Metrics: metrics})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	return service, governor, metrics, root
}

func get(t *testing.T, url string) (int, []byte) {
	t.Helper()
	response, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, body
}

func TestFileAndHealthEndpoints(t *testing.T) {
	service, _, _, _ := newTestServer(t, 100, 4)
	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	status, body := get(t, httpServer.URL+"/healthz")
	if status != http.StatusOK || !strings.Contains(string(body), `"status":"ok"`) {
		t.Fatalf("health status=%d body=%s", status, body)
	}
	status, body = get(t, httpServer.URL+"/files?path=payload.txt")
	if status != http.StatusOK || string(body) != "hello fdguard" {
		t.Fatalf("file status=%d body=%q", status, body)
	}
	status, body = get(t, httpServer.URL+"/files?path=../secret")
	if status != http.StatusBadRequest {
		t.Fatalf("traversal status=%d body=%s", status, body)
	}
}

func TestHealthyMetricsMeetSLO(t *testing.T) {
	service, _, metrics, _ := newTestServer(t, 200, 8)
	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	for i := 0; i < 200; i++ {
		status, body := get(t, httpServer.URL+"/files?path=payload.txt&priority=high")
		if status != http.StatusOK {
			t.Fatalf("request %d status=%d body=%s", i, status, body)
		}
	}
	snapshot := metrics.Snapshot()
	if snapshot.HealthyAttempts != 200 {
		t.Fatalf("attempts = %d", snapshot.HealthyAttempts)
	}
	if snapshot.HealthyOpenFailures != 0 {
		t.Fatalf("open failures = %d", snapshot.HealthyOpenFailures)
	}
	if snapshot.HealthyP99Millis > 120 {
		t.Fatalf("p99 = %vms", snapshot.HealthyP99Millis)
	}

	status, body := get(t, httpServer.URL+"/stats")
	if status != http.StatusOK {
		t.Fatalf("stats status=%d body=%s", status, body)
	}
	var stats statsResponse
	if err := json.Unmarshal(body, &stats); err != nil {
		t.Fatal(err)
	}
	if stats.Healthy.OpenFailures != 0 || stats.Healthy.P99Millis > 120 {
		t.Fatalf("unexpected stats: %+v", stats.Healthy)
	}
	if stats.FDs.PeakRatio > 1.2 {
		t.Fatalf("peak ratio = %v", stats.FDs.PeakRatio)
	}
}

func TestLowPriorityDefersWhileHealthyRequestSucceeds(t *testing.T) {
	service, governor, metrics, root := newTestServer(t, 50, 2)
	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()
	opener := func() (*os.File, error) { return os.Open(filepath.Join(root, "payload.txt")) }

	var leases []*fdguard.Lease
	for {
		lease, err := governor.OpenFile(context.Background(), fdguard.PriorityLow, opener)
		if err == fdguard.ErrDeferred {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		leases = append(leases, lease)
	}
	defer func() {
		for _, lease := range leases {
			_ = lease.Close()
		}
	}()

	status, body := get(t, httpServer.URL+"/files?path=payload.txt&priority=low")
	if status != http.StatusTooManyRequests {
		t.Fatalf("low request status=%d body=%s", status, body)
	}
	status, body = get(t, httpServer.URL+"/files?path=payload.txt&priority=high")
	if status != http.StatusOK {
		t.Fatalf("healthy request status=%d body=%s", status, body)
	}
	if metrics.Snapshot().LowDeferred == 0 {
		t.Fatal("expected a low-priority deferral metric")
	}
	if governor.Stats().HighFailures != 0 {
		t.Fatal("healthy request should not consume a failure")
	}
}

func TestPrometheusContainsSLOSignals(t *testing.T) {
	service, _, _, _ := newTestServer(t, 100, 4)
	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()
	get(t, httpServer.URL+"/files?path=payload.txt")
	status, body := get(t, httpServer.URL+"/metrics")
	if status != http.StatusOK {
		t.Fatalf("metrics status=%d", status)
	}
	for _, want := range []string{
		"fdguard_fd_cap",
		"fdguard_fd_peak_ratio",
		"fdguard_healthy_open_failure_ratio",
		"fdguard_healthy_request_p99_millis",
		"fdguard_slo_healthy_open_failure_ok",
		"fdguard_slo_healthy_p99_ok",
		"fdguard_slo_fd_peak_ok",
	} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("metrics missing %s:\n%s", want, body)
		}
	}
}

func TestLowPriorityResponsesDoNotHoarKeepAliveConnections(t *testing.T) {
	service, _, _, _ := newTestServer(t, 100, 4)
	request := httptest.NewRequest(http.MethodGet, "/files?path=payload.txt&priority=low", nil)
	response := httptest.NewRecorder()
	service.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if got := response.Header().Get("Connection"); got != "close" {
		t.Fatalf("Connection header = %q, want close", got)
	}
}

func TestLowPriorityFastDefersUnderConnectionPressure(t *testing.T) {
	service, governor, metrics, _ := newTestServer(t, 100, 4)
	for i := 0; i < 15; i++ {
		if err := governor.AcquireConnection(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer governor.ReleaseConnection()
	}
	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	status, body := get(t, httpServer.URL+"/files?path=payload.txt&priority=low")
	if status != http.StatusTooManyRequests {
		t.Fatalf("low request status=%d body=%s", status, body)
	}
	status, body = get(t, httpServer.URL+"/files?path=payload.txt&priority=high")
	if status != http.StatusOK {
		t.Fatalf("healthy request status=%d body=%s", status, body)
	}
	if metrics.Snapshot().LowDeferred != 1 || governor.Stats().LowDeferred != 1 {
		t.Fatalf("deferral metrics: http=%+v governor=%+v", metrics.Snapshot(), governor.Stats())
	}
}
