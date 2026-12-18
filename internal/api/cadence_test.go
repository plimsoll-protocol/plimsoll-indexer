package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const thirtyDays = 720 * time.Hour

type cadenceFake struct {
	*fake
	rows  []store.ReporterAssetCadence
	err   error
	asked string
}

func (f *cadenceFake) ReporterCadence(_ context.Context, reporter string) ([]store.ReporterAssetCadence, error) {
	f.asked = reporter
	return f.rows, f.err
}

// newCadenceFake returns a fake whose reporter list contains the address the
// cadence tests ask about, so requireReporter finds it.
func newCadenceFake(rows ...store.ReporterAssetCadence) *cadenceFake {
	f := &cadenceFake{fake: newFake(), rows: rows}
	f.fake.reporterList = []coverage.Reporter{
		{Address: lockReporter, Role: coverage.RoleAuditor, Name: "Acme", Active: true},
	}
	return f
}

// serveWithInterval runs the API over a Reader with a reporting interval set.
func serveWithInterval(t *testing.T, r Reader, interval time.Duration) *httptest.Server {
	t.Helper()
	s := &Server{
		Store: r, CORS: []string{"*"},
		Log:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:              func() time.Time { return now },
		ReporterInterval: interval,
	}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return srv
}

const otherSAC = "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC"

func TestCadenceEndpointDeadlines(t *testing.T) {
	// One figure is 31 days old, so its 30-day deadline passed a day ago; the
	// other is 10 days old and has 20 days left.
	stale := now.Add(-31 * 24 * time.Hour)
	fresh := now.Add(-10 * 24 * time.Hour)
	f := newCadenceFake(
		store.ReporterAssetCadence{SAC: sac, Tier: coverage.TierIssuerSigned, AsOf: stale, PostedAt: stale},
		store.ReporterAssetCadence{SAC: otherSAC, Tier: coverage.TierAuditorSigned, AsOf: fresh, PostedAt: fresh},
	)
	srv := serveWithInterval(t, f, thirtyDays)

	body := get(t, srv, "/v1/reporters/"+lockReporter+"/cadence", http.StatusOK)
	if body["address"] != lockReporter || f.asked != lockReporter {
		t.Errorf("address = %v, store asked for %q", body["address"], f.asked)
	}
	if got := body["interval_seconds"].(float64); got != thirtyDays.Seconds() {
		t.Errorf("interval_seconds = %v, want %v", got, thirtyDays.Seconds())
	}
	if body["overdue"] != true || body["overdue_count"].(float64) != 1 {
		t.Errorf("overdue = %v, overdue_count = %v; want true and 1",
			body["overdue"], body["overdue_count"])
	}
	// The soonest deadline is the stale asset's, which passed a day ago.
	wantNext := stale.Add(thirtyDays).Format(time.RFC3339Nano)
	if body["next_due_at"] != wantNext || body["next_due_sac"] != sac {
		t.Errorf("next_due_at = %v (%v), want %v (%v)",
			body["next_due_at"], body["next_due_sac"], wantNext, sac)
	}

	assets := body["assets"].([]any)
	if len(assets) != 2 {
		t.Fatalf("assets = %v, want 2", assets)
	}
	first := assets[0].(map[string]any)
	if first["sac"] != sac || first["overdue"] != true {
		t.Errorf("first asset = %+v, want the overdue one first", first)
	}
	if got := first["overdue_by_seconds"].(float64); got != (24 * time.Hour).Seconds() {
		t.Errorf("overdue_by_seconds = %v, want one day", got)
	}
	if first["tier"] != coverage.TierName(coverage.TierIssuerSigned) {
		t.Errorf("tier = %v, want the tier of the asset's latest report", first["tier"])
	}
	second := assets[1].(map[string]any)
	if second["sac"] != otherSAC || second["overdue"] != false || second["overdue_by_seconds"] != nil {
		t.Errorf("second asset = %+v, want the fresh one not overdue", second)
	}
	if second["due_at"] != fresh.Add(thirtyDays).Format(time.RFC3339Nano) {
		t.Errorf("due_at = %v, want as_of plus the interval", second["due_at"])
	}
}

func TestCadenceEndpointWithoutAnInterval(t *testing.T) {
	// REPORTER_STALE_THRESHOLD=0 disables the staleness check, so nothing is
	// ever due and the endpoint says so instead of inventing a deadline.
	stale := now.Add(-365 * 24 * time.Hour)
	f := newCadenceFake(store.ReporterAssetCadence{SAC: sac, Tier: coverage.TierIssuerSigned, AsOf: stale, PostedAt: stale})
	srv := serveWithInterval(t, f, 0)

	body := get(t, srv, "/v1/reporters/"+lockReporter+"/cadence", http.StatusOK)
	if body["interval_seconds"] != nil || body["next_due_at"] != nil || body["next_due_sac"] != nil {
		t.Errorf("no interval: interval_seconds = %v, next_due_at = %v, next_due_sac = %v; want all null",
			body["interval_seconds"], body["next_due_at"], body["next_due_sac"])
	}
	if body["overdue"] != false || body["overdue_count"].(float64) != 0 {
		t.Errorf("overdue = %v, count = %v; want false and 0 with no interval",
			body["overdue"], body["overdue_count"])
	}
	asset := body["assets"].([]any)[0].(map[string]any)
	if asset["due_at"] != nil || asset["overdue"] != false {
		t.Errorf("asset = %+v, want no deadline", asset)
	}
	// The report itself is still reported, deadline or not.
	if asset["last_report_as_of"] != stale.Format(time.RFC3339Nano) {
		t.Errorf("last_report_as_of = %v, want %v", asset["last_report_as_of"], stale)
	}
}

func TestCadenceEndpointWithNoReports(t *testing.T) {
	// A registered reporter who has never posted: no deadline to miss yet.
	srv := serveWithInterval(t, newCadenceFake(), thirtyDays)

	body := get(t, srv, "/v1/reporters/"+lockReporter+"/cadence", http.StatusOK)
	if body["next_due_at"] != nil || body["overdue"] != false {
		t.Errorf("next_due_at = %v, overdue = %v; want null and false",
			body["next_due_at"], body["overdue"])
	}
	if list, ok := body["assets"].([]any); !ok || len(list) != 0 {
		t.Errorf("assets = %v, want an empty array", body["assets"])
	}
	if body["as_of"] != now.Format(time.RFC3339Nano) {
		t.Errorf("as_of = %v, want the evaluation time", body["as_of"])
	}
}

func TestCadenceEndpointErrors(t *testing.T) {
	srv := serveWithInterval(t, newCadenceFake(), thirtyDays)
	if body := get(t, srv, "/v1/reporters/nope/cadence", http.StatusBadRequest); body["code"] != codeInvalidReporterAddress {
		t.Errorf("bad address code = %v", body["code"])
	}

	stranger := "GAAZI4TCR3TY5OJHCTJC2A4QSY6CJWJH5IAJTGKIN2ER7LBNVKOCCWN7"
	if body := get(t, srv, "/v1/reporters/"+stranger+"/cadence", http.StatusNotFound); body["code"] != codeReporterNotFound {
		t.Errorf("unknown reporter code = %v", body["code"])
	}

	// A store without the query says so rather than reporting no deadlines.
	plain := serveWithInterval(t, newFake(), thirtyDays)
	if body := get(t, plain, "/v1/reporters/"+lockReporter+"/cadence", http.StatusNotImplemented); body["code"] != codeUnsupportedByStore {
		t.Errorf("unsupported store code = %v", body["code"])
	}
}
