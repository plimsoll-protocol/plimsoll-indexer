package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRunBatchPushesAndKeepsTheExitCode(t *testing.T) {
	var paths []string
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.WriteHeader(status)
	}))
	defer srv.Close()
	var stderr bytes.Buffer
	exit := func(code int) func() int { return func() int { return code } }

	t.Setenv("PUSHGATEWAY_URL", "")
	if code := runBatch("replay", &stderr, exit(3)); code != 3 || len(paths) != 0 || stderr.Len() != 0 {
		t.Errorf("without a gateway: code %d, pushes %v, stderr %q", code, paths, stderr.String())
	}

	t.Setenv("PUSHGATEWAY_URL", srv.URL)
	if code := runBatch("replay", &stderr, exit(3)); code != 3 || len(paths) != 1 || !strings.HasSuffix(paths[0], "/command/replay") {
		t.Errorf("with a gateway: code %d, pushes %v", code, paths)
	}

	status = http.StatusBadGateway
	if code := runBatch("replay", &stderr, exit(0)); code != 0 || !strings.Contains(stderr.String(), "metrics not pushed") {
		t.Errorf("failing gateway: code %d, stderr %q", code, stderr.String())
	}

	stderr.Reset()
	t.Setenv("PUSHGATEWAY_URL", "http://user:hunter2@gateway.example")
	if code := runBatch("replay", &stderr, exit(0)); code != 0 || stderr.Len() == 0 || strings.Contains(stderr.String(), "hunter2") {
		t.Errorf("credentials in the URL: code %d, stderr %q", code, stderr.String())
	}
}
