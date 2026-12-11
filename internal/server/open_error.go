package server

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"

	"fdguard/internal/fdguard"
)

func classifyOpenError(err error) (status int, deferred bool) {
	switch {
	case errors.Is(err, fdguard.ErrDeferred):
		return http.StatusTooManyRequests, true
	case errors.Is(err, fdguard.ErrPressure),
		errors.Is(err, fdguard.ErrClosed),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, context.Canceled):
		return http.StatusServiceUnavailable, false
	case errors.Is(err, fs.ErrNotExist):
		return http.StatusNotFound, false
	case errors.Is(err, fs.ErrPermission):
		return http.StatusForbidden, false
	default:
		return http.StatusInternalServerError, false
	}
}

func writeOpenError(w http.ResponseWriter, status int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error": err.Error(),
	})
}
