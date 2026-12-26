package loadtest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunKeepsTheConfiguredNumberInFlight(t *testing.T) {
	const concurrency = 50
	var inFlight, peak atomic.Int64
	full := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		if n == concurrency {
			select {
			case <-full:
			default:
				close(full)
			}
		}
		select {
		case <-full:
		case <-r.Context().Done():
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	res, err := Run(context.Background(), Config{
		BaseURL: srv.URL, Paths: []string{"/a", "/b"}, Concurrency: concurrency, Requests: 120, Timeout: 20 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if peak.Load() != concurrency {
		t.Errorf("peak in flight = %d, want %d", peak.Load(), concurrency)
	}
	if res.Requests != 120 || res.Failed != 0 || res.Status[200] != 120 || res.Bytes != 240 {
		t.Errorf("result = %+v", res)
	}
}

func TestRunCountsFailures(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bad":
			w.WriteHeader(http.StatusInternalServerError)
		case "/slow":
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	cfg := Config{BaseURL: srv.URL, Paths: []string{"/ok", "/bad", "/slow"}, Concurrency: 3, Requests: 9, Timeout: 200 * time.Millisecond}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res.Failed != 6 || res.Failures["/bad: status 500"] != 3 || res.Status[200] != 3 || len(res.latencies) != 6 {
		t.Errorf("result = %+v", res)
	}

	cfg.Paths = []string{"/ok"}
	cfg.Check = func(string, int, []byte) error { return errors.New("wrong body") }
	if res, _ = Run(context.Background(), cfg); res.Failures["wrong body"] != 9 {
		t.Errorf("Check was not applied: %+v", res)
	}
	if out := res.String(); !strings.Contains(out, "failed 9: wrong body") || !strings.Contains(out, "status 200: 9") {
		t.Errorf("report:\n%s", out)
	}
}

func TestRunRejectsConfigurationsThatCannotRun(t *testing.T) {
	ok := Config{BaseURL: "http://localhost", Paths: []string{"/"}, Concurrency: 2, Requests: 2, Timeout: time.Second}
	for name, change := range map[string]func(*Config){
		"no url":                        func(c *Config) { c.BaseURL = "" },
		"no paths":                      func(c *Config) { c.Paths = nil },
		"no concurrency":                func(c *Config) { c.Concurrency = 0 },
		"fewer requests than in flight": func(c *Config) { c.Requests = 1 },
		"no timeout":                    func(c *Config) { c.Timeout = 0 },
	} {
		cfg := ok
		change(&cfg)
		if _, err := Run(context.Background(), cfg); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Run(ctx, ok); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
}

func TestLatencyIsTheNearestRank(t *testing.T) {
	var r Result
	if r.Latency(0.99) != 0 || r.Throughput() != 0 {
		t.Error("an empty result must report zeros")
	}
	for i := 1; i <= 100; i++ {
		r.latencies = append(r.latencies, time.Duration(i))
	}
	for q, want := range map[float64]time.Duration{0: 1, 0.5: 50, 0.95: 95, 0.99: 99, 1: 100} {
		if got := r.Latency(q); got != want {
			t.Errorf("Latency(%v) = %d, want %d", q, got, want)
		}
	}
}
