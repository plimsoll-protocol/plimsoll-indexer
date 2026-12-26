package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/config"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/metrics"
)

// runBatch runs a one-off subcommand and, when PUSHGATEWAY_URL is set, pushes
// how it went. Pushing never changes the command's exit code: a reindex that
// succeeded did so whether or not monitoring heard of it.
func runBatch(command string, stderr io.Writer, run func() int) int {
	start := time.Now()
	code := run()
	gateway, err := config.LoadPushgateway()
	if err != nil {
		fmt.Fprintf(stderr, "%s: metrics not pushed: %v\n", command, err)
		return code
	}
	if gateway.URL == "" {
		return code
	}
	pusher := metrics.Pusher{URL: gateway.URL, Username: gateway.Username, Password: gateway.Password}
	// Not the command's own context: an interrupted run is worth reporting.
	if err := pusher.Push(context.Background(), metrics.BatchRun{
		Command: command, Start: start, End: time.Now(), ExitCode: code,
	}); err != nil {
		fmt.Fprintf(stderr, "%s: metrics not pushed: %v\n", command, err)
	}
	return code
}
