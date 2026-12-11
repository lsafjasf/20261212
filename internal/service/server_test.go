package service

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fallbackread/internal/engine"
	"fallbackread/internal/storage"
)

const serviceVolume = 8 * storage.BlockSize

func newTestServer(t *testing.T) (*Server, *engine.Engine) {
	t.Helper()
	extents, err := storage.BuildMixedExtents(serviceVolume, 2, 2)
	if err != nil {
		t.Fatalf("build extents: %v", err)
	}
	table, err := storage.NewExtentTable(extents)
	if err != nil {
		t.Fatalf("new table: %v", err)
	}
	device, err := storage.NewDevice(storage.DefaultDeviceConfig(serviceVolume))
	if err != nil {
		t.Fatalf("new device: %v", err)
	}
	eng := engine.New(engine.Config{Device: device, Table: table})
	return New(eng, table), eng
}

func doJSON(t *testing.T, handler http.Handler, method, target string, body any) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	var reader *bytes.Buffer
	if body != nil {
		encoded, _ := json.Marshal(body)
		reader = bytes.NewBuffer(encoded)
	} else {
		reader = bytes.NewBuffer(nil)
	}
	request := httptest.NewRequest(method, target, reader)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	var decoded map[string]any
	if response.Code >= 200 && response.Code < 300 && response.Header().Get("Content-Type") == "application/json" {
		if err := json.Unmarshal(response.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("decode response: %v", err)
		}
	}
	return response, decoded
}

func TestModeEndpoints(t *testing.T) {
	server, eng := newTestServer(t)
	defer server.Close()

	response, body := doJSON(t, server.Handler(), http.MethodGet, "/v1/mode", nil)
	if response.Code != http.StatusOK || body["mode"] != string(engine.ModeAligned) {
		t.Fatalf("mode get = %d %v", response.Code, body)
	}

	response, body = doJSON(t, server.Handler(), http.MethodPost, "/v1/mode", map[string]string{"mode": "direct"})
	if response.Code != http.StatusOK || eng.Mode() != engine.ModeDirect {
		t.Fatalf("mode set = %d %v", response.Code, body)
	}

	response, _ = doJSON(t, server.Handler(), http.MethodPost, "/v1/mode", map[string]string{"mode": "nope"})
	if response.Code != http.StatusBadRequest {
		t.Fatalf("bad mode status = %d, want 400", response.Code)
	}
}

func TestOnlineReadEndpoint(t *testing.T) {
	server, _ := newTestServer(t)
	defer server.Close()

	request := httptest.NewRequest(http.MethodGet, "/v1/read?offset=0&length=4096", nil)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("read status = %d", response.Code)
	}
	if response.Body.Len() != storage.BlockSize {
		t.Fatalf("read bytes = %d, want %d", response.Body.Len(), storage.BlockSize)
	}

	request = httptest.NewRequest(http.MethodGet, "/v1/read?offset=0&length=65537", nil)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("oversized read status = %d, want 400", response.Code)
	}
}

func TestScanLifecycleEndpoints(t *testing.T) {
	server, eng := newTestServer(t)
	defer server.Close()

	response, body := doJSON(t, server.Handler(), http.MethodPost, "/v1/scans", map[string]int64{
		"offset": 0,
		"length": serviceVolume,
		"chunk":  2 * storage.BlockSize,
	})
	if response.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", response.Code, response.Body.String())
	}
	scanID, _ := body["scan_id"].(string)
	if scanID == "" {
		t.Fatal("missing scan_id")
	}

	var received int64
	for {
		response, body = doJSON(t, server.Handler(), http.MethodPost, "/v1/scans/next", map[string]string{"scan_id": scanID})
		if response.Code != http.StatusOK {
			t.Fatalf("next status = %d body=%s", response.Code, response.Body.String())
		}
		if completed, _ := body["completed"].(bool); completed {
			break
		}
		encoded, _ := body["bytes_b64"].(string)
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatalf("decode chunk: %v", err)
		}
		offset := int64(body["offset"].(float64))
		if !storage.Verify(0x51A17, offset, data) {
			t.Fatalf("content mismatch at %d", offset)
		}
		received += int64(len(data))
	}
	if received != serviceVolume {
		t.Fatalf("received = %d, want %d", received, serviceVolume)
	}
	if eng.Mode() != engine.ModeDirect {
		t.Fatal("scan over legacy extents should leave engine in direct mode")
	}

	response, _ = doJSON(t, server.Handler(), http.MethodDelete, "/v1/scans", map[string]string{"scan_id": scanID})
	if response.Code != http.StatusOK {
		t.Fatalf("delete status = %d", response.Code)
	}
	response, _ = doJSON(t, server.Handler(), http.MethodPost, "/v1/scans/next", map[string]string{"scan_id": scanID})
	if response.Code != http.StatusNotFound {
		t.Fatalf("deleted scan status = %d, want 404", response.Code)
	}
}
