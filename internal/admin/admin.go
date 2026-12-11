// Package admin exposes the runtime control plane: tier switches take effect
// immediately on the shared buffer pool, with no restart and no impact on
// in-flight connections.
package admin

import (
	"encoding/json"
	"net/http"

	"uid4/netd/internal/bufpool"
	"uid4/netd/internal/server"
)

// Handler builds the control-plane HTTP handler.
func Handler(srv *server.Server) http.Handler {
	mux := http.NewServeMux()
	pool := srv.Pool()

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"tier": pool.Tier(),
			"pool": srv.Snapshot(),
		})
	})

	mux.HandleFunc("POST /tier", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Tier string `json:"tier"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest,
				map[string]string{"error": "invalid JSON body"})
			return
		}
		if err := pool.SetTier(body.Tier); err != nil {
			status := http.StatusBadRequest
			if err != bufpool.ErrUnknownTier {
				status = http.StatusInternalServerError
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"tier": pool.Tier(),
			"note": "tier switched at runtime; in-flight buffers unaffected",
		})
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, srv.Snapshot())
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
