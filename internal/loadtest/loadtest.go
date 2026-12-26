// Package loadtest sends concurrent requests to the indexer's API and measures
// the answers (#365). The API's load test and cmd/loadtest both run on it.
package loadtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// maxBodyBytes bounds how much of one response is read.
const maxBodyBytes = 32 << 20

// Config describes one run.
type Config struct {
	// BaseURL is the API's address, without a trailing slash.
	BaseURL string
	// Paths are requested in turn.
	Paths []string
	// Concurrency is how many requests are in flight at once.
	Concurrency int
	// Requests is how many are sent in total; at least Concurrency.
	Requests int
	// Timeout bounds one request, its body included.
	Timeout time.Duration
	// Check, when set, judges a response; an error counts as a failure.
	// Without it, any status other than 200 is a failure. It is called
	// concurrently.
	Check func(path string, status int, body []byte) error
}

// Result is what a run measured.
type Result struct {
	Requests int
	Failed   int
	// Failures counts the failed requests by reason.
	Failures map[string]int
	// Status counts the responses by status code.
	Status  map[int]int
	Bytes   int64
	Elapsed time.Duration
	// latencies of the requests that got a full response, sorted.
	latencies []time.Duration
}

// Latency returns the latency that the fraction q (0 to 1) of the answered
// requests did not exceed, or 0 when none was answered.
func (r Result) Latency(q float64) time.Duration {
	if len(r.latencies) == 0 {
		return 0
	}
	// The nearest-rank percentile: always a latency that was measured.
	rank := int(q*float64(len(r.latencies))+0.999999) - 1
	return r.latencies[min(max(rank, 0), len(r.latencies)-1)]
}

// Throughput is the answered requests per second.
func (r Result) Throughput() float64 {
	if r.Elapsed <= 0 {
		return 0
	}
	return float64(len(r.latencies)) / r.Elapsed.Seconds()
}

// String renders the result for a terminal or a test log.
func (r Result) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "requests: %d, failed: %d, elapsed: %s, throughput: %.0f/s, read: %.1f MiB\n",
		r.Requests, r.Failed, r.Elapsed.Round(time.Millisecond), r.Throughput(), float64(r.Bytes)/(1<<20))
	fmt.Fprintf(&b, "latency:  p50 %s, p95 %s, p99 %s, max %s\n",
		r.Latency(0.50).Round(time.Microsecond), r.Latency(0.95).Round(time.Microsecond),
		r.Latency(0.99).Round(time.Microsecond), r.Latency(1).Round(time.Microsecond))
	codes := make([]int, 0, len(r.Status))
	for code := range r.Status {
		codes = append(codes, code)
	}
	slices.Sort(codes)
	for _, code := range codes {
		fmt.Fprintf(&b, "status %d: %d\n", code, r.Status[code])
	}
	reasons := make([]string, 0, len(r.Failures))
	for reason := range r.Failures {
		reasons = append(reasons, reason)
	}
	slices.Sort(reasons)
	for _, reason := range reasons {
		fmt.Fprintf(&b, "failed %d: %s\n", r.Failures[reason], reason)
	}
	return b.String()
}

// Run sends cfg.Requests requests from cfg.Concurrency workers that start
// together, and returns once each is answered or has failed. The error is only
// for a configuration that cannot run or a cancelled ctx; failed requests are
// in the Result.
func Run(ctx context.Context, cfg Config) (Result, error) {
	switch {
	case cfg.BaseURL == "" || len(cfg.Paths) == 0:
		return Result{}, errors.New("load test needs a base URL and at least one path")
	case cfg.Concurrency < 1:
		return Result{}, errors.New("load test concurrency must be positive")
	case cfg.Requests < cfg.Concurrency:
		return Result{}, fmt.Errorf("%d requests cannot keep %d in flight", cfg.Requests, cfg.Concurrency)
	case cfg.Timeout <= 0:
		return Result{}, errors.New("load test timeout must be positive")
	}

	// The default transport keeps two idle connections per host, so it would
	// spend the run opening new ones.
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        cfg.Concurrency,
		MaxIdleConnsPerHost: cfg.Concurrency,
		TLSHandshakeTimeout: cfg.Timeout,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: cfg.Timeout}

	res := Result{Failures: map[string]int{}, Status: map[int]int{}}
	var (
		mu    sync.Mutex
		next  atomic.Int64
		wg    sync.WaitGroup
		start = make(chan struct{})
	)
	for range cfg.Concurrency {
		wg.Go(func() {
			<-start
			for ctx.Err() == nil {
				n := next.Add(1) - 1
				if n >= int64(cfg.Requests) {
					return
				}
				path := cfg.Paths[n%int64(len(cfg.Paths))]
				began := time.Now()
				status, body, err := fetch(ctx, client, cfg.BaseURL+path)
				took := time.Since(began)
				answered := err == nil
				if answered {
					err = judge(cfg, path, status, body)
				}

				mu.Lock()
				res.Requests++
				if answered {
					res.Status[status]++
					res.Bytes += int64(len(body))
					res.latencies = append(res.latencies, took)
				}
				if err != nil {
					res.Failed++
					res.Failures[err.Error()]++
				}
				mu.Unlock()
			}
		})
	}
	began := time.Now()
	close(start)
	wg.Wait()
	res.Elapsed = time.Since(began)
	slices.Sort(res.latencies)
	if err := ctx.Err(); err != nil {
		return res, fmt.Errorf("load test interrupted: %w", err)
	}
	return res, nil
}

func judge(cfg Config, path string, status int, body []byte) error {
	if cfg.Check != nil {
		return cfg.Check(path, status, body)
	}
	if status != http.StatusOK {
		return fmt.Errorf("%s: status %d", path, status)
	}
	return nil
}

func fetch(ctx context.Context, client *http.Client, url string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("build request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return 0, nil, fmt.Errorf("read body: %w", err)
	}
	if len(body) > maxBodyBytes {
		return 0, nil, fmt.Errorf("body larger than %d bytes", maxBodyBytes)
	}
	return resp.StatusCode, body, nil
}
