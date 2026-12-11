package service

import (
	"encoding/json"
	"net/http"
	"time"

	"fallbackread/internal/engine"
)

type scanCreateRequest struct {
	Offset int64 `json:"offset"`
	Length int64 `json:"length"`
	Chunk  int64 `json:"chunk"`
}

type scanCreateResponse struct {
	ScanID string `json:"scan_id"`
	Offset int64  `json:"offset"`
	Length int64  `json:"length"`
	Chunk  int64  `json:"chunk"`
}

type scanNextRequest struct {
	ScanID string `json:"scan_id"`
}

type scanNextResponse struct {
	ScanID           string `json:"scan_id"`
	Offset           int64  `json:"offset"`
	Length           int64  `json:"length"`
	Cursor           int64  `json:"cursor"`
	End              int64  `json:"end"`
	Completed        bool   `json:"completed"`
	FallbackSwitched bool   `json:"fallback_switched"`
	BytesB64         string `json:"bytes_b64"`
}

type scanDeleteRequest struct {
	ScanID string `json:"scan_id"`
}

func (s *Server) handleScanCreate(w http.ResponseWriter, r *http.Request) {
	var request scanCreateRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	scanner, err := s.engine.NewScan(r.Context(), engine.ScanOptions{
		Offset: request.Offset,
		Length: request.Length,
		Chunk:  request.Chunk,
	})
	if err != nil {
		mapError(w, err)
		return
	}

	s.scanMu.Lock()
	s.nextScanID++
	id := "scan-" + itoa(int64(s.nextScanID))
	s.scans[id] = &scanSession{scanner: scanner, expires: time.Now().Add(s.scanIdle)}
	s.scanMu.Unlock()

	cursor, end := scanner.Progress()
	writeJSON(w, http.StatusCreated, scanCreateResponse{
		ScanID: id,
		Offset: cursor,
		Length: end - cursor,
		Chunk:  request.Chunk,
	})
}

func (s *Server) handleScanNext(w http.ResponseWriter, r *http.Request) {
	var request scanNextRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	session, ok := s.takeSession(request.ScanID)
	if !ok {
		writeError(w, http.StatusNotFound, "unknown_scan", "scan session not found or expired")
		return
	}

	result, err := session.scanner.Next()
	cursor, end := session.scanner.Progress()
	s.touchSession(request.ScanID, session)
	if err == engine.ScanEOF {
		writeJSON(w, http.StatusOK, scanNextResponse{
			ScanID:           request.ScanID,
			Cursor:           cursor,
			End:              end,
			Completed:        true,
			FallbackSwitched: session.scanner.FallbackSwitched,
		})
		return
	}
	if err != nil {
		mapError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, scanNextResponse{
		ScanID:           request.ScanID,
		Offset:           result.Offset,
		Length:           int64(len(result.Data)),
		Cursor:           cursor,
		End:              end,
		FallbackSwitched: session.scanner.FallbackSwitched,
		BytesB64:         base64Bytes(result.Data),
	})
}

func (s *Server) handleScanDelete(w http.ResponseWriter, r *http.Request) {
	var request scanDeleteRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	s.scanMu.Lock()
	_, ok := s.scans[request.ScanID]
	delete(s.scans, request.ScanID)
	s.scanMu.Unlock()
	if !ok {
		writeError(w, http.StatusNotFound, "unknown_scan", "scan session not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"scan_id": request.ScanID, "status": "deleted"})
}

func (s *Server) takeSession(id string) (*scanSession, bool) {
	s.scanMu.Lock()
	defer s.scanMu.Unlock()
	session, ok := s.scans[id]
	return session, ok
}

func (s *Server) touchSession(id string, session *scanSession) {
	s.scanMu.Lock()
	defer s.scanMu.Unlock()
	session.expires = time.Now().Add(s.scanIdle)
	s.scans[id] = session
}
