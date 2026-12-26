package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestQueryTimeoutsNormalize(t *testing.T) {
	got := QueryTimeouts{}.normalized()
	if got.Default <= 0 || got.Read <= 0 || got.Write <= 0 || got.Migration <= 0 || got.Ping <= 0 {
		t.Fatalf("zero timeouts normalized to %+v, want all positive", got)
	}

	got = QueryTimeouts{Default: 5 * time.Second}.normalized()
	if got.Default != 5*time.Second || got.Read != 5*time.Second || got.Write != 5*time.Second {
		t.Fatalf("inherited timeouts = %+v, want read/write 5s", got)
	}

	got = QueryTimeouts{Read: time.Second, Write: 2 * time.Second}.normalized()
	if got.Read != time.Second || got.Write != 2*time.Second {
		t.Fatalf("explicit timeouts = %+v", got)
	}
}

func TestTimeoutTracerClassifiesSQL(t *testing.T) {
	tracer := queryTimeoutTracer{timeouts: QueryTimeouts{
		Read:  time.Second,
		Write: 2 * time.Second,
	}.normalized()}
	cases := []struct {
		sql  string
		want time.Duration
	}{
		{"SELECT 1", time.Second},
		{"  select * from assets", time.Second},
		{"-- comment\nSELECT 1", time.Second},
		{"/* comment */ SELECT 1", time.Second},
		{"INSERT INTO assets VALUES (1)", 2 * time.Second},
		{"UPDATE assets SET code = 'X'", 2 * time.Second},
		{"DELETE FROM assets", 2 * time.Second},
		{"REFRESH MATERIALIZED VIEW latest_coverage", 2 * time.Second},
		{"WITH x AS (DELETE FROM assets RETURNING *) SELECT * FROM x", 2 * time.Second},
	}
	for _, c := range cases {
		if got := tracer.timeoutFor(context.Background(), c.sql); got != c.want {
			t.Errorf("timeoutFor(%q) = %v, want %v", c.sql, got, c.want)
		}
	}

	migrationCtx := withQueryType(context.Background(), queryTypeMigration)
	if got := tracer.timeoutFor(migrationCtx, "SELECT 1"); got != DefaultQueryTimeouts().Migration {
		t.Errorf("migration-tagged SELECT timeout = %v, want migration timeout", got)
	}
}

func TestStoreAppliesConfiguredQueryTimeouts(t *testing.T) {
	url := newDatabase(t)
	timeouts := QueryTimeouts{
		Default:   time.Second,
		Read:      50 * time.Millisecond,
		Write:     2 * time.Second,
		Migration: 2 * time.Minute,
		Ping:      time.Second,
	}
	s, err := OpenWithConfig(context.Background(), url, "", timeouts)
	if err != nil {
		t.Fatalf("OpenWithConfig: %v", err)
	}
	t.Cleanup(s.Close)

	// A read that outlives the read timeout is cancelled.
	var one int
	err = s.pool.QueryRow(context.Background(), "SELECT 1 FROM pg_sleep(0.3)").Scan(&one)
	if err == nil {
		t.Fatal("slow read succeeded despite a 50ms read timeout")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "deadline") &&
		!strings.Contains(strings.ToLower(err.Error()), "canceled") &&
		!strings.Contains(strings.ToLower(err.Error()), "cancelled") {
		t.Fatalf("slow read error = %v, want a timeout/cancel error", err)
	}

	// The same statement classified as a write uses the longer write timeout.
	if _, err := s.pool.Exec(withQueryType(context.Background(), queryTypeWrite), "SELECT pg_sleep(0.1)"); err != nil {
		t.Fatalf("write with a 2s timeout failed: %v", err)
	}
}
