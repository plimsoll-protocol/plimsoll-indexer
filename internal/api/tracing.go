package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

const (
	// RequestIDHeader is the response and request header carrying the request's
	// correlation id.
	RequestIDHeader = "X-Request-ID"
	// CorrelationIDHeader is accepted as an alternative inbound header and
	// returned alongside RequestIDHeader so clients using either convention can
	// correlate logs with responses.
	CorrelationIDHeader = "X-Correlation-ID"

	maxRequestIDLen = 128
)

type requestIDKey struct{}

// RequestIDFromContext returns the correlation id attached to ctx, or "".
func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

func withRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// validRequestID accepts bounded, log-safe ids. Rejecting anything else keeps
// client input out of log structure and response headers unmodified.
func validRequestID(id string) bool {
	if id == "" || len(id) > maxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == ':' {
			continue
		}
		return false
	}
	return true
}

var requestIDFallback atomic.Uint64

func newRequestID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return hex.EncodeToString(buf[:])
	}
	return fmt.Sprintf("req-%d-%d", time.Now().UnixNano(), requestIDFallback.Add(1))
}

func requestIDFromRequest(r *http.Request) string {
	for _, header := range []string{RequestIDHeader, CorrelationIDHeader} {
		if id := strings.TrimSpace(r.Header.Get(header)); id != "" && validRequestID(id) {
			return id
		}
	}
	return newRequestID()
}

func (s *Server) logger(r *http.Request) *slog.Logger {
	log := s.Log
	if log == nil {
		log = slog.Default()
	}
	if id := RequestIDFromContext(r.Context()); id != "" {
		return log.With("request_id", id, "correlation_id", id)
	}
	return log
}

// tracing assigns every request a correlation id, returns it in the response
// headers, and logs one completion line with the same id. Handlers and
// middleware use logger(r) so every log entry made while serving the request
// carries the id too.
func (s *Server) tracing(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := requestIDFromRequest(r)
		r = r.WithContext(withRequestID(r.Context(), id))
		w.Header().Set(RequestIDHeader, id)
		w.Header().Set(CorrelationIDHeader, id)

		start := time.Now()
		rec := &statusResponseWriter{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		attrs := []any{
			"request_id", id,
			"correlation_id", id,
			"method", r.Method,
			"path", r.URL.Path,
			"status", status,
			"duration_ms", float64(time.Since(start).Microseconds()) / 1000,
		}
		if r.Pattern != "" {
			attrs = append(attrs, "route", r.Pattern)
		}
		s.logger(r).Info("http request", attrs...)
	})
}

// statusResponseWriter records the response status for request logging without
// hiding the interfaces the response writer may implement.
type statusResponseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusResponseWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
