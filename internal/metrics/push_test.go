package metrics

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

type pushed struct {
	method, path, user, password string
	families                     map[string]*dto.MetricFamily
}

func pushGateway(t *testing.T, status int) (*httptest.Server, *pushed) {
	t.Helper()
	got := &pushed{families: map[string]*dto.MetricFamily{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.method, got.path = r.Method, r.URL.Path
		got.user, got.password, _ = r.BasicAuth()
		dec := expfmt.NewDecoder(r.Body, expfmt.ResponseFormat(r.Header))
		for {
			f := &dto.MetricFamily{}
			if err := dec.Decode(f); err == io.EOF {
				break
			} else if err != nil {
				t.Errorf("decode pushed metrics: %v", err)
				break
			}
			got.families[f.GetName()] = f
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

func TestPushReportsARun(t *testing.T) {
	srv, got := pushGateway(t, http.StatusOK)
	end := time.Unix(1_800_000_000, 0)
	run := BatchRun{Command: "reindex", Start: end.Add(-90 * time.Second), End: end}
	if err := (Pusher{URL: srv.URL, Username: "u", Password: "p"}).Push(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	// POST adds to the group; PUT would erase the last success on a failure.
	if got.method != http.MethodPost || got.path != "/metrics/job/plimsoll-indexer-batch/command/reindex" {
		t.Errorf("pushed with %s %s", got.method, got.path)
	}
	if got.user != "u" || got.password != "p" {
		t.Errorf("basic auth = %q, %q", got.user, got.password)
	}
	for name, want := range map[string]float64{
		"plimsoll_batch_duration_seconds":               90,
		"plimsoll_batch_exit_code":                      0,
		"plimsoll_batch_last_run_timestamp_seconds":     1_800_000_000,
		"plimsoll_batch_last_success_timestamp_seconds": 1_800_000_000,
	} {
		f := got.families[name]
		if f == nil || f.Metric[0].GetGauge().GetValue() != want {
			t.Errorf("%s = %v, want %v", name, f, want)
		}
	}
	if got.families["plimsoll_reports_ingested_total"] == nil {
		t.Error("ingest counters were not pushed")
	}
	if got.families["plimsoll_assets_active"] != nil || got.families["go_goroutines"] != nil {
		t.Error("metrics of the server were pushed")
	}
}

func TestPushLeavesTheLastSuccessAfterAFailure(t *testing.T) {
	srv, got := pushGateway(t, http.StatusOK)
	if err := (Pusher{URL: srv.URL}).Push(context.Background(), BatchRun{Command: "backup", ExitCode: 1}); err != nil {
		t.Fatal(err)
	}
	if got.families["plimsoll_batch_last_success_timestamp_seconds"] != nil {
		t.Error("a failed run pushed a success time")
	}
	if f := got.families["plimsoll_batch_exit_code"]; f == nil || f.Metric[0].GetGauge().GetValue() != 1 {
		t.Errorf("exit code = %v, want 1", f)
	}
}

func TestPushReportsAnErrorFromTheGateway(t *testing.T) {
	srv, _ := pushGateway(t, http.StatusInternalServerError)
	err := (Pusher{URL: srv.URL, Username: "u", Password: "hunter2"}).Push(context.Background(), BatchRun{Command: "backup"})
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("push = %v, want an error without the password", err)
	}
}
