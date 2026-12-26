package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestResponseCacheCachesGetAndExpires(t *testing.T) {
	now := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	cache := NewResponseCache(CacheConfig{
		DefaultTTL: 30 * time.Second,
		Now:        func() time.Time { return now },
	})
	h := cache.Handler("/v1/test", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/test", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"ok":true}` {
		t.Fatalf("first response = %d %q", rec.Code, rec.Body.String())
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", calls.Load())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/test", nil))
	if calls.Load() != 1 {
		t.Fatalf("cached call reached handler; calls = %d, want 1", calls.Load())
	}
	if rec.Header().Get("X-Cache") != "HIT" {
		t.Fatalf("X-Cache = %q, want HIT", rec.Header().Get("X-Cache"))
	}

	now = now.Add(31 * time.Second)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/test", nil))
	if calls.Load() != 2 {
		t.Fatalf("expired entry did not re-read; calls = %d, want 2", calls.Load())
	}
}

func TestResponseCachePerEndpointTTL(t *testing.T) {
	cache := NewResponseCache(CacheConfig{
		DefaultTTL: 30 * time.Second,
		TTLs:       map[string]time.Duration{"/v1/test": 0},
	})
	if ttl := cache.TTL("/v1/test"); ttl != 0 {
		t.Fatalf("TTL = %s, want 0 for disabled route", ttl)
	}
	if ttl := cache.TTL("/v1/other"); ttl != 30*time.Second {
		t.Fatalf("TTL = %s, want default 30s", ttl)
	}
	var calls atomic.Int32
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	h := cache.Handler("/v1/test", next)
	for range 2 {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/test", nil))
	}
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2 when route cache is disabled", calls.Load())
	}
}

func TestResponseCacheSkipsCredentialsAndNoStore(t *testing.T) {
	cache := NewResponseCache(CacheConfig{DefaultTTL: time.Minute})
	var calls atomic.Int32
	h := cache.Handler("/v1/test", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Query().Get("nostore") != "" {
			w.Header().Set("Cache-Control", "no-store")
		}
		_, _ = io.WriteString(w, "ok")
	}))

	req := httptest.NewRequest(http.MethodGet, "/v1/test", nil)
	req.Header.Set("X-Api-Key", "secret")
	h.ServeHTTP(httptest.NewRecorder(), req)
	h.ServeHTTP(httptest.NewRecorder(), req)
	if calls.Load() != 2 {
		t.Fatalf("authenticated requests were cached; calls = %d, want 2", calls.Load())
	}

	for range 2 {
		req := httptest.NewRequest(http.MethodGet, "/v1/test?nostore=1", nil)
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	if calls.Load() != 4 {
		t.Fatalf("no-store responses were cached; calls = %d, want 4", calls.Load())
	}
}

func TestServerRequestBodyLimit(t *testing.T) {
	s := &Server{
		Store:               &fake{},
		Log:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:                 func() time.Time { return now },
		MaxRequestBodyBytes: 32,
	}
	h := s.Handler()

	req := httptest.NewRequest(http.MethodPost, "/v1/coverage-webhooks", strings.NewReader(strings.Repeat("x", 64)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413; body: %s", rec.Code, rec.Body.String())
	}
}
