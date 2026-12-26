package metrics

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/push"
)

// PushJob is the job label of everything pushed to the Pushgateway.
const PushJob = "plimsoll-indexer-batch"

// pushTimeout bounds one push, so an unreachable gateway cannot keep a finished
// command from exiting.
const pushTimeout = 10 * time.Second

// Pusher pushes the metrics of short-lived commands to a Prometheus
// Pushgateway. Such a command ends before a scrape would reach it.
type Pusher struct {
	URL      string
	Username string
	Password string
}

// BatchRun is one finished command.
type BatchRun struct {
	// Command is the subcommand, and the grouping label: each command keeps
	// its own last run on the gateway.
	Command  string
	Start    time.Time
	End      time.Time
	ExitCode int
}

// Push sends the run's outcome with the ingest and database metrics the process
// collected while it ran.
//
// It adds to the command's group rather than replacing it, so the last success
// stays on the gateway when a later run fails.
func (p Pusher) Push(ctx context.Context, run BatchRun) error {
	ctx, cancel := context.WithTimeout(ctx, pushTimeout)
	defer cancel()

	pusher := push.New(p.URL, PushJob).
		Grouping("command", run.Command).
		Client(&http.Client{Timeout: pushTimeout}).
		Collector(batchGauge("last_run_timestamp_seconds", "Unix time the command last finished.", unixSeconds(run.End))).
		Collector(batchGauge("duration_seconds", "How long the command's last run took.", run.End.Sub(run.Start).Seconds())).
		Collector(batchGauge("exit_code", "Exit code of the command's last run; 0 is success.", float64(run.ExitCode))).
		// Only what a command itself does: the API's and the live ingester's
		// gauges would be pushed as misleading zeros.
		Collector(EventsIngestedTotal).
		Collector(ReportsIngestedTotal).
		Collector(DBQueryDuration)
	if run.ExitCode == 0 {
		pusher.Collector(batchGauge("last_success_timestamp_seconds", "Unix time the command last succeeded.", unixSeconds(run.End)))
	}
	if p.Username != "" || p.Password != "" {
		pusher.BasicAuth(p.Username, p.Password)
	}
	if err := pusher.AddContext(ctx); err != nil {
		return fmt.Errorf("push metrics of %s: %w", run.Command, err)
	}
	return nil
}

func batchGauge(name, help string, value float64) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "plimsoll", Subsystem: "batch", Name: name, Help: help,
	})
	g.Set(value)
	return g
}

func unixSeconds(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 }
