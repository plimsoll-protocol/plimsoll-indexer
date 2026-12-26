package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

func tracingServer(logs *bytes.Buffer, reader Reader) *Server {
	return &Server{
		Store: reader,
		CORS:  []string{"*"},
		Log:   slog.New(slog.NewJSONHandler(logs, nil)),
		Now:   func() time.Time { return now },
	}
}

func logLines(t *testing.T, logs *bytes.Buffer) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func TestRequestIDGeneratedAndLogged(t *testing.T) {
	var logs bytes.Buffer
	srv := httptest.NewServer(tracingServer(&logs, newFake()).Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/network")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	id := resp.Header.Get(RequestIDHeader)
	if id == "" {
		t.Fatal("response is missing X-Request-ID")
	}
	if got := resp.Header.Get(CorrelationIDHeader); got != id {
		t.Fatalf("X-Correlation-ID = %q, want %q", got, id)
	}
	entries := logLines(t, &logs)
	found := false
	for _, entry := range entries {
		if entry["msg"] == "http request" {
			found = true
			if entry["request_id"] != id || entry["correlation_id"] != id {
				t.Errorf("completion log ids = %v/%v, want %s", entry["request_id"], entry["correlation_id"], id)
			}
			if entry["method"] != http.MethodGet || entry["path"] != "/v1/network" || entry["status"] != float64(http.StatusOK) {
				t.Errorf("completion log = %+v", entry)
			}
			if _, ok := entry["duration_ms"]; !ok {
				t.Errorf("completion log has no duration_ms: %+v", entry)
			}
		}
	}
	if !found {
		t.Fatalf("no http request log entry in %s", logs.String())
	}
}

func TestRequestIDFromClientHeaderUsedEverywhere(t *testing.T) {
	var logs bytes.Buffer
	reader := &failingAssetReader{fake: newFake(), err: errors.New("boom")}
	srv := httptest.NewServer(tracingServer(&logs, reader).Handler())
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/assets/"+sac, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(RequestIDHeader, "client-request-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", resp.StatusCode)
	}
	if got := resp.Header.Get(RequestIDHeader); got != "client-request-123" {
		t.Fatalf("X-Request-ID = %q, want client value", got)
	}
	entries := logLines(t, &logs)
	sawFailure := false
	for _, entry := range entries {
		if entry["request_id"] != "client-request-123" {
			continue
		}
		if entry["msg"] == "request failed" {
			sawFailure = true
		}
	}
	if !sawFailure {
		t.Fatalf("handler error log missing request_id: %s", logs.String())
	}
}

func TestInvalidRequestIDIsReplaced(t *testing.T) {
	var logs bytes.Buffer
	s := tracingServer(&logs, newFake())
	h := s.Handler()
	req := httptest.NewRequest(http.MethodGet, "/v1/network", nil)
	req.Header.Set(RequestIDHeader, "bad id with spaces")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	id := rec.Header().Get(RequestIDHeader)
	if id == "" || id == "bad id with spaces" || !validRequestID(id) {
		t.Fatalf("X-Request-ID = %q, want a generated valid id", id)
	}
}

func TestCorrelationIDHeaderAccepted(t *testing.T) {
	var logs bytes.Buffer
	s := tracingServer(&logs, newFake())
	req := httptest.NewRequest(http.MethodGet, "/v1/network", nil)
	req.Header.Set(CorrelationIDHeader, "corr-456")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if got := rec.Header().Get(RequestIDHeader); got != "corr-456" {
		t.Fatalf("X-Request-ID = %q, want corr-456", got)
	}
}

type failingAssetReader struct {
	*fake
	err error
}

func (f *failingAssetReader) GetAsset(context.Context, string) (coverage.Asset, error) {
	return coverage.Asset{}, f.err
}
