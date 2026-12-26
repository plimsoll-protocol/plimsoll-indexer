package api

import (
	"bytes"
	"net/http"
	"strings"
	"sync"
	"time"
)

// CacheConfig configures the in-memory GET response cache.
//
// DefaultTTL applies to every cacheable route that has no explicit entry in
// TTLs. A pattern in TTLs overrides the default for that route; a zero value
// disables caching for it. Patterns are the route patterns in routes.go, such
// as "/v1/stats" or "/v1/assets/{sac}".
type CacheConfig struct {
	DefaultTTL time.Duration
	TTLs       map[string]time.Duration
	// Now overrides the clock; nil uses time.Now.
	Now func() time.Time
	// MaxEntries bounds the cache size. Zero uses defaultCacheEntries.
	MaxEntries int
}

const defaultCacheEntries = 1024

// ResponseCache stores successful GET responses in memory for a configurable
// TTL per API route. It is safe for concurrent use.
type ResponseCache struct {
	defaultTTL time.Duration
	ttls       map[string]time.Duration
	maxEntries int
	now        func() time.Time

	mu      sync.Mutex
	entries map[string]cacheEntry
}

type cacheEntry struct {
	status  int
	header  http.Header
	body    []byte
	expires time.Time
}

// NewResponseCache returns a cache configured with cfg. A nil TTLs map and a
// zero DefaultTTL leaves every route uncached.
func NewResponseCache(cfg CacheConfig) *ResponseCache {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = defaultCacheEntries
	}
	ttls := make(map[string]time.Duration, len(cfg.TTLs))
	for pattern, ttl := range cfg.TTLs {
		ttls[pattern] = ttl
	}
	return &ResponseCache{
		defaultTTL: cfg.DefaultTTL,
		ttls:       ttls,
		maxEntries: cfg.MaxEntries,
		now:        cfg.Now,
		entries:    make(map[string]cacheEntry),
	}
}

// TTL returns the cache lifetime for pattern. A zero duration means the route
// is not cached.
func (c *ResponseCache) TTL(pattern string) time.Duration {
	if c == nil {
		return 0
	}
	if ttl, ok := c.ttls[pattern]; ok {
		return ttl
	}
	return c.defaultTTL
}

// Handler wraps the handler for one route pattern with response caching. Only
// GET requests whose TTL is positive are cached. Requests carrying API
// credentials and responses that set Cache-Control: no-store or no-cache are
// never stored, so private and live endpoints cannot leak through the cache.
func (c *ResponseCache) Handler(pattern string, next http.Handler) http.Handler {
	ttl := c.TTL(pattern)
	if ttl <= 0 || !cacheablePattern(pattern) {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !cacheableRequest(r) {
			next.ServeHTTP(w, r)
			return
		}
		key := pattern + "?" + r.URL.RawQuery
		if entry, ok := c.get(key); ok {
			copyHeaders(w.Header(), entry.header)
			w.Header().Set("X-Cache", "HIT")
			w.WriteHeader(entry.status)
			_, _ = w.Write(entry.body)
			return
		}

		rec := newCacheRecorder(w)
		next.ServeHTTP(rec, r)
		if rec.status == http.StatusOK && cacheableResponse(rec.header) {
			rec.header.Set("X-Cache", "MISS")
			c.put(key, cacheEntry{
				status:  rec.status,
				header:  rec.snapshotHeader(),
				body:    append([]byte(nil), rec.body.Bytes()...),
				expires: c.now().Add(ttl),
			})
		}
		rec.flush()
	})
}

func cacheablePattern(pattern string) bool {
	switch pattern {
	case "/healthz", "/livez", "/readyz", "/healthz/db", "/metrics",
		"/v1/events", "/openapi.yaml", "/docs":
		return false
	}
	return !strings.HasPrefix(pattern, "/v1/events/")
}

func cacheableRequest(r *http.Request) bool {
	if r.Header.Get("Authorization") != "" || r.Header.Get("X-Api-Key") != "" {
		return false
	}
	return !strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}

func cacheableResponse(h http.Header) bool {
	cc := strings.ToLower(h.Get("Cache-Control"))
	return !strings.Contains(cc, "no-store") && !strings.Contains(cc, "no-cache")
}

func (c *ResponseCache) get(key string) (cacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return cacheEntry{}, false
	}
	if !c.now().Before(entry.expires) {
		delete(c.entries, key)
		return cacheEntry{}, false
	}
	return entry, true
}

func (c *ResponseCache) put(key string, entry cacheEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= c.maxEntries {
		now := c.now()
		for k, e := range c.entries {
			if !now.Before(e.expires) {
				delete(c.entries, k)
			}
		}
		for k := range c.entries {
			if len(c.entries) < c.maxEntries {
				break
			}
			delete(c.entries, k)
		}
	}
	c.entries[key] = entry
}

func copyHeaders(dst, src http.Header) {
	for k, values := range src {
		for _, v := range values {
			dst.Add(k, v)
		}
	}
}

// cacheRecorder buffers one handler response so it can be stored after the
// handler returns. Headers are written to the real ResponseWriter when the
// handler writes its status or body.
type cacheRecorder struct {
	w           http.ResponseWriter
	header      http.Header
	body        bytes.Buffer
	status      int
	wroteHeader bool
}

func newCacheRecorder(w http.ResponseWriter) *cacheRecorder {
	return &cacheRecorder{w: w, header: make(http.Header), status: http.StatusOK}
}

func (r *cacheRecorder) Header() http.Header { return r.header }

func (r *cacheRecorder) WriteHeader(status int) {
	if r.wroteHeader {
		return
	}
	r.status = status
	r.wroteHeader = true
}

func (r *cacheRecorder) Write(p []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	return r.body.Write(p)
}

// Flush is a no-op; buffered responses are written in flush.
func (r *cacheRecorder) Flush() {}

// Unwrap exposes the underlying writer to http.ResponseController.
func (r *cacheRecorder) Unwrap() http.ResponseWriter { return r.w }

func (r *cacheRecorder) snapshotHeader() http.Header {
	h := make(http.Header, len(r.header))
	for k, values := range r.header {
		h[k] = append([]string(nil), values...)
	}
	return h
}

// flush copies the buffered status and body to the real writer. The caller's
// handler may have already written to the real header only through this
// recorder, so the headers are copied here too.
func (r *cacheRecorder) flush() {
	copyHeaders(r.w.Header(), r.header)
	r.w.WriteHeader(r.status)
	_, _ = r.w.Write(r.body.Bytes())
}
