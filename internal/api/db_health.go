package api

import (
	"context"
	"net/http"
	"time"
)

// dbHealthTimeout bounds the probe, so a stalled database or an exhausted pool
// answers 503 instead of holding the request open.
const dbHealthTimeout = 2 * time.Second

// dbHealthJSON is the body of GET /v1/health/db. Its names are the ones issue
// #130 specifies.
type dbHealthJSON struct {
	OK              bool    `json:"ok"`
	LatencyMs       float64 `json:"latencyMs"`
	OpenConnections int32   `json:"openConnections"`
	IdleConnections int32   `json:"idleConnections"`
}

// dbHealth serves GET /v1/health/db. /healthz does not depend on it.
func (s *Server) dbHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), dbHealthTimeout)
	defer cancel()
	h, err := s.Store.DBHealth(ctx)
	body := dbHealthJSON{
		OK:              err == nil,
		LatencyMs:       float64(h.Latency.Microseconds()) / 1000,
		OpenConnections: h.OpenConnections,
		IdleConnections: h.IdleConnections,
	}
	w.Header().Set("Cache-Control", "no-store")
	if err != nil {
		// The cause can name the host and the user, so it is only logged.
		s.Log.Warn("database health check failed", "err", err, "latency", h.Latency)
		writeErrorDetails(w, http.StatusServiceUnavailable, codeDBUnavailable, "database is unavailable", map[string]any{
			"ok":              body.OK,
			"latencyMs":       body.LatencyMs,
			"openConnections": body.OpenConnections,
			"idleConnections": body.IdleConnections,
		})
		return
	}
	writeJSON(w, http.StatusOK, body)
}
