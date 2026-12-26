// Command loadtest sends concurrent requests to a running indexer and prints
// latency percentiles, throughput and failures. It exits 1 when the run misses
// the limits given on the command line. Point it only at an instance you
// operate.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/loadtest"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run returns the exit code: 0 when the run met its limits, 1 when it did not,
// 2 for a command line that cannot run.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("loadtest", flag.ContinueOnError)
	fs.SetOutput(stderr)
	url := fs.String("url", "http://localhost:8080", "base URL of the indexer")
	paths := fs.String("paths", "/v1/assets,/v1/reporters,/healthz", "comma-separated paths, requested in turn")
	concurrency := fs.Int("concurrency", 1000, "requests in flight at once")
	requests := fs.Int("requests", 10000, "requests in total")
	timeout := fs.Duration("timeout", 30*time.Second, "limit for one request")
	maxFailed := fs.Float64("max-failed", 0, "fraction of requests that may fail (0 to 1)")
	maxP99 := fs.Duration("max-p99", 0, "highest acceptable p99 latency; 0 accepts any")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	cfg := loadtest.Config{
		BaseURL:     strings.TrimRight(*url, "/"),
		Concurrency: *concurrency,
		Requests:    *requests,
		Timeout:     *timeout,
	}
	for _, p := range strings.Split(*paths, ",") {
		if p = strings.TrimSpace(p); p != "" {
			cfg.Paths = append(cfg.Paths, "/"+strings.TrimLeft(p, "/"))
		}
	}
	res, err := loadtest.Run(ctx, cfg)
	if err != nil && res.Requests == 0 {
		fmt.Fprintf(stderr, "loadtest: %v\n", err)
		return 2
	}
	fmt.Fprint(stdout, res)
	if err != nil {
		fmt.Fprintf(stderr, "loadtest: %v\n", err)
		return 1
	}

	code := 0
	if failed := float64(res.Failed) / float64(res.Requests); failed > *maxFailed {
		fmt.Fprintf(stderr, "loadtest: %.2f%% of requests failed, limit %.2f%%\n", failed*100, *maxFailed*100)
		code = 1
	}
	if p99 := res.Latency(0.99); *maxP99 > 0 && p99 > *maxP99 {
		fmt.Fprintf(stderr, "loadtest: p99 latency %s, limit %s\n", p99, *maxP99)
		code = 1
	}
	return code
}
