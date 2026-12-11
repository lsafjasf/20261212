package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"allocpools/internal/content"
	"allocpools/internal/pool"
)

func newTestServer(t *testing.T) (*httptest.Server, *Server) {
	t.Helper()
	cfg := pool.Config{
		SmallCapacity:     32 << 20,
		LargeCapacity:     32 << 20,
		SmallThreshold:    64 << 10,
		CommittedCapacity: 64 << 20,
	}
	p, err := pool.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	app := New(p)
	server := httptest.NewServer(app)
	t.Cleanup(func() {
		server.Close()
		app.Close()
	})
	return server, app
}

func postJSON(t *testing.T, client *http.Client, url string, body any, result any) int {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Post(url, "application/json", bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if result != nil && len(payload) > 0 {
		if err := json.Unmarshal(payload, result); err != nil {
			t.Fatalf("decode %q: %v", payload, err)
		}
	}
	return response.StatusCode
}

type allocateResponse struct {
	ID         uint64 `json:"id"`
	Size       int    `json:"size"`
	Zone       string `json:"zone"`
	Generation uint64 `json:"generation"`
	Seed       uint64 `json:"seed"`
	Checksum   string `json:"checksum"`
}

func TestObjectBytesSurviveReconfigure(t *testing.T) {
	server, _ := newTestServer(t)
	client := server.Client()

	var allocated allocateResponse
	status := postJSON(t, client, server.URL+"/v1/allocate", map[string]any{
		"size":   32768,
		"seed":   42,
		"ttl_ms": 60000,
	}, &allocated)
	if status != http.StatusCreated {
		t.Fatalf("allocate status = %d", status)
	}
	if allocated.ID == 0 || allocated.Generation == 0 || allocated.Checksum == "" {
		t.Fatalf("incomplete allocate response: %+v", allocated)
	}

	before := fetchObject(t, client, fmt.Sprintf("%s/v1/objects/%d", server.URL, allocated.ID))
	if !content.Verify(before, allocated.Seed) {
		t.Fatal("object was not initialized with the declared pattern")
	}
	original := append([]byte(nil), before...)

	for i := 0; i < 4; i++ {
		small, large := int64(48<<20), int64(16<<20)
		if i%2 == 1 {
			small, large = 16<<20, 48<<20
		}
		status = postJSON(t, client, server.URL+"/v1/reconfigure", map[string]any{
			"small_capacity": small,
			"large_capacity": large,
		}, nil)
		if status != http.StatusOK {
			t.Fatalf("reconfigure status = %d", status)
		}
	}

	after := fetchObject(t, client, fmt.Sprintf("%s/v1/objects/%d", server.URL, allocated.ID))
	if !bytes.Equal(original, after) {
		t.Fatal("object bytes changed across reconfiguration")
	}

	var verified map[string]any
	status = postJSON(t, client, fmt.Sprintf("%s/v1/verify/%d", server.URL, allocated.ID), nil, &verified)
	if status != http.StatusOK || verified["valid"] != true {
		t.Fatalf("verify status=%d result=%v", status, verified)
	}

	var fresh allocateResponse
	status = postJSON(t, client, server.URL+"/v1/allocate", map[string]any{
		"size": 1024,
		"seed": 99,
	}, &fresh)
	if status != http.StatusCreated {
		t.Fatalf("post-reconfigure allocate status = %d", status)
	}
	if fresh.Generation <= allocated.Generation {
		t.Fatalf("new allocation used stale generation %d", fresh.Generation)
	}
}

func TestReleaseAndStats(t *testing.T) {
	server, _ := newTestServer(t)
	client := server.Client()

	var allocated allocateResponse
	status := postJSON(t, client, server.URL+"/v1/allocate", map[string]any{
		"size": 256,
		"seed": 7,
	}, &allocated)
	if status != http.StatusCreated {
		t.Fatalf("allocate status = %d", status)
	}

	var stats map[string]any
	response, err := client.Get(server.URL + "/v1/stats")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewDecoder(response.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if stats["objects"] != float64(1) {
		t.Fatalf("object count = %v", stats["objects"])
	}

	status = postJSON(t, client, server.URL+"/v1/release", map[string]any{"id": allocated.ID}, nil)
	if status != http.StatusOK {
		t.Fatalf("release status = %d", status)
	}
	response, err = client.Get(fmt.Sprintf("%s/v1/objects/%d", server.URL, allocated.ID))
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("released object status = %d", response.StatusCode)
	}
}

func fetchObject(t *testing.T, client *http.Client, url string) []byte {
	t.Helper()
	response, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", url, response.StatusCode, data)
	}
	return data
}
