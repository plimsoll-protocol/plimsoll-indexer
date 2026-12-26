package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

func TestDBHealthEndpoint(t *testing.T) {
	srv := server()
	defer srv.Close()
	body := get(t, srv, "/v1/health/db", http.StatusOK)
	want := map[string]any{"ok": true, "latencyMs": 1.5, "openConnections": 4.0, "idleConnections": 3.0}
	if len(body) != len(want) {
		t.Errorf("body %+v, want exactly %+v", body, want)
	}
	for k, v := range want {
		if body[k] != v {
			t.Errorf("%s = %v, want %v", k, body[k], v)
		}
	}
}

// stalledDB answers Ping but never finishes a probe.
type stalledDB struct {
	Reader
	probing chan struct{}
}

func (s stalledDB) DBHealth(ctx context.Context) (store.DBHealth, error) {
	close(s.probing)
	<-ctx.Done()
	return store.DBHealth{Latency: 2 * time.Second, OpenConnections: 4}, errors.Join(errors.New("host db.internal"), ctx.Err())
}

func TestDBHealthFailureIs503AndLeavesHealthzAlone(t *testing.T) {
	db := stalledDB{Reader: &fake{}, probing: make(chan struct{})}
	s := &Server{Store: db, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: func() time.Time { return now }}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	type result struct {
		status int
		err    error
	}
	probe := make(chan result, 1)
	go func() {
		resp, err := http.Get(srv.URL + "/v1/health/db")
		if err != nil {
			probe <- result{err: err}
			return
		}
		resp.Body.Close()
		probe <- result{status: resp.StatusCode}
	}()
	<-db.probing
	get(t, srv, "/healthz", http.StatusOK)
	select {
	case r := <-probe:
		t.Fatalf("the probe ended before /healthz answered: %+v", r)
	default:
	}
	if r := <-probe; r.err != nil || r.status != http.StatusServiceUnavailable {
		t.Fatalf("stalled probe = %+v, want 503 after the timeout", r)
	}
}

type brokenDB struct{ Reader }

func (brokenDB) DBHealth(context.Context) (store.DBHealth, error) {
	return store.DBHealth{Latency: time.Millisecond, OpenConnections: 2}, errors.New("host db.internal refused")
}

func TestDBHealthErrorBody(t *testing.T) {
	s := &Server{Store: brokenDB{&fake{}}, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: time.Now}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	body := get(t, srv, "/v1/health/db", http.StatusServiceUnavailable)
	details, _ := body["details"].(map[string]any)
	if body["code"] != "db_unavailable" || body["message"] != "database is unavailable" ||
		details["ok"] != false || details["latencyMs"] != 1.0 || details["openConnections"] != 2.0 || details["idleConnections"] != 0.0 {
		t.Errorf("body %+v", body)
	}
}
