package metrics

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestGrafanaDashboardTemplate covers issue #318: the dashboard template is
// valid JSON, uses the datasource variable, and every metric expression names a
// metric the indexer actually exposes.
func TestGrafanaDashboardTemplate(t *testing.T) {
	data, err := os.ReadFile("../../deploy/grafana/plimsoll-indexer.json")
	if err != nil {
		t.Fatalf("read dashboard: %v", err)
	}
	var dash struct {
		Title  string `json:"title"`
		UID    string `json:"uid"`
		Panels []struct {
			Title   string `json:"title"`
			Type    string `json:"type"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
		Templating struct {
			List []struct {
				Name string `json:"name"`
				Type string `json:"type"`
			} `json:"list"`
		} `json:"templating"`
	}
	if err := json.Unmarshal(data, &dash); err != nil {
		t.Fatalf("dashboard is not valid JSON: %v", err)
	}
	if dash.Title == "" || dash.UID == "" {
		t.Fatalf("dashboard has no title or uid: %+v", dash)
	}
	if len(dash.Panels) == 0 {
		t.Fatal("dashboard has no panels")
	}
	if len(dash.Templating.List) == 0 || dash.Templating.List[0].Name != "datasource" || dash.Templating.List[0].Type != "datasource" {
		t.Fatalf("dashboard has no datasource variable: %+v", dash.Templating.List)
	}

	defined := knownMetricNames()
	metricToken := regexp.MustCompile(`plimsoll_[a-z0-9_]+`)
	for _, panel := range dash.Panels {
		if panel.Title == "" || panel.Type == "" {
			t.Fatalf("panel has no title or type: %+v", panel)
		}
		if len(panel.Targets) == 0 {
			t.Fatalf("panel %q has no targets", panel.Title)
		}
		for _, target := range panel.Targets {
			if strings.TrimSpace(target.Expr) == "" {
				t.Fatalf("panel %q has an empty expression", panel.Title)
			}
			for _, token := range metricToken.FindAllString(target.Expr, -1) {
				base := strings.TrimSuffix(token, "_bucket")
				if !defined[token] && !defined[base] {
					t.Fatalf("panel %q queries unknown metric %q", panel.Title, token)
				}
			}
		}
	}
}

// knownMetricNames lists every plimsoll metric defined in this package: the
// process-wide collectors plus the per-instance observer and drift gauges.
func knownMetricNames() map[string]bool {
	names := map[string]bool{}
	for _, c := range []string{
		"plimsoll_ingest_lag_ledgers",
		"plimsoll_reports_per_minute",
		"plimsoll_assets_active",
		"plimsoll_db_query_duration_seconds_bucket",
		"plimsoll_db_query_duration_seconds",
		"plimsoll_reports_ingested_total",
		"plimsoll_events_ingested_total",
		"plimsoll_ingest_last_event_age_seconds",
		"plimsoll_http_request_duration_seconds_bucket",
		"plimsoll_http_request_duration_seconds",
		"plimsoll_ingested_ledger",
		"plimsoll_supply_posts_attempted_total",
		"plimsoll_supply_posts_succeeded_total",
		"plimsoll_supply_posts_failed_total",
		"plimsoll_http_requests_total",
		"plimsoll_supply_post_last_age_seconds",
		"plimsoll_rpc_last_seen_ledger",
		"plimsoll_rpc_ledger_drift_ledgers",
	} {
		names[c] = true
	}
	return names
}
