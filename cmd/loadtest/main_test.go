package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRunExitCodes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/broken" {
			w.WriteHeader(http.StatusInternalServerError)
		}
		time.Sleep(time.Millisecond)
	}))
	defer srv.Close()
	base := []string{"-url", srv.URL + "/", "-concurrency", "4", "-requests", "8"}
	for name, tc := range map[string]struct {
		args   []string
		code   int
		stderr string
	}{
		"all answered":      {[]string{"-paths", "ok, /fine"}, 0, ""},
		"failures":          {[]string{"-paths", "/ok,/broken"}, 1, "50.00% of requests failed"},
		"accepted failures": {[]string{"-paths", "/ok,/broken", "-max-failed", "0.5"}, 0, ""},
		"too slow":          {[]string{"-max-p99", "1ns"}, 1, "p99 latency"},
		"no paths":          {[]string{"-paths", ","}, 2, "at least one path"},
		"unknown flag":      {[]string{"-nope"}, 2, "not defined"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(context.Background(), append(base[:len(base):len(base)], tc.args...), &stdout, &stderr); code != tc.code {
				t.Errorf("exit code %d, want %d\n%s%s", code, tc.code, &stdout, &stderr)
			}
			if !strings.Contains(stderr.String(), tc.stderr) {
				t.Errorf("stderr = %q", stderr.String())
			}
		})
	}
}
