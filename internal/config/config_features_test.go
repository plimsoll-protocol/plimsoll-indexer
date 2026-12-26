package config

import (
	"strings"
	"testing"
	"time"
)

func TestIngestBatchSizeConfiguration(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.IngestBatchSize != 200 {
		t.Errorf("default IngestBatchSize = %d, want 200", got.IngestBatchSize)
	}

	t.Setenv("INGEST_BATCH_SIZE", "500")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.IngestBatchSize != 500 {
		t.Errorf("IngestBatchSize = %d, want 500", got.IngestBatchSize)
	}

	for _, value := range []string{"0", "-1", "many"} {
		t.Run(value, func(t *testing.T) {
			setBase(t)
			t.Setenv("INGEST_BATCH_SIZE", value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "INGEST_BATCH_SIZE") {
				t.Fatalf("INGEST_BATCH_SIZE=%q: want validation error, got %v", value, err)
			}
		})
	}
}

func TestDBTimeoutsConfiguration(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DBQueryTimeout != 30*time.Second || got.DBReadTimeout != 30*time.Second ||
		got.DBWriteTimeout != 30*time.Second || got.DBMigrationTimeout != 5*time.Minute ||
		got.DBPingTimeout != 5*time.Second {
		t.Errorf("default DB timeouts = %+v", got)
	}

	setBase(t)
	t.Setenv("DB_READ_TIMEOUT", "2s")
	t.Setenv("DB_WRITE_TIMEOUT", "45s")
	t.Setenv("DB_MIGRATION_TIMEOUT", "10m")
	t.Setenv("DB_PING_TIMEOUT", "1s")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DBReadTimeout != 2*time.Second || got.DBWriteTimeout != 45*time.Second ||
		got.DBMigrationTimeout != 10*time.Minute || got.DBPingTimeout != time.Second {
		t.Errorf("DB timeouts = %+v", got)
	}

	// An unset read/write timeout inherits DB_QUERY_TIMEOUT.
	setBase(t)
	t.Setenv("DB_QUERY_TIMEOUT", "7s")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DBReadTimeout != 7*time.Second || got.DBWriteTimeout != 7*time.Second {
		t.Errorf("inherited DB timeouts = %+v", got)
	}

	// The DB_QUERY_TIMEOUT_* aliases are accepted too.
	setBase(t)
	t.Setenv("DB_QUERY_TIMEOUT_READ", "3s")
	t.Setenv("DB_QUERY_TIMEOUT_WRITE", "4s")
	t.Setenv("DB_QUERY_TIMEOUT_MIGRATION", "6m")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DBReadTimeout != 3*time.Second || got.DBWriteTimeout != 4*time.Second ||
		got.DBMigrationTimeout != 6*time.Minute {
		t.Errorf("alias DB timeouts = %+v", got)
	}

	for _, name := range []string{"DB_QUERY_TIMEOUT", "DB_READ_TIMEOUT", "DB_WRITE_TIMEOUT", "DB_MIGRATION_TIMEOUT", "DB_PING_TIMEOUT"} {
		t.Run(name, func(t *testing.T) {
			setBase(t)
			t.Setenv(name, "notaduration")
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("%s: want duration validation error, got %v", name, err)
			}
		})
	}
	for _, name := range []string{"DB_QUERY_TIMEOUT", "DB_READ_TIMEOUT", "DB_WRITE_TIMEOUT", "DB_MIGRATION_TIMEOUT", "DB_PING_TIMEOUT"} {
		t.Run(name+"_zero", func(t *testing.T) {
			setBase(t)
			t.Setenv(name, "0s")
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("%s=0s: want positive duration error, got %v", name, err)
			}
		})
	}
}

func TestCORSOriginValidation(t *testing.T) {
	cases := []struct {
		value string
		want  string
	}{
		{"https://App.Example.com/", "https://app.example.com"},
		{"https://a.example.com:8443", "https://a.example.com:8443"},
	}
	for _, c := range cases {
		setBase(t)
		t.Setenv("CORS_ORIGINS", c.value)
		got, err := Load()
		if err != nil {
			t.Fatalf("CORS_ORIGINS=%q: %v", c.value, err)
		}
		if len(got.CORSOrigins) != 1 || got.CORSOrigins[0] != c.want {
			t.Fatalf("CORS_ORIGINS=%q -> %v, want [%s]", c.value, got.CORSOrigins, c.want)
		}
	}
	for _, bad := range []string{
		"https://app.example.com/path",
		"https://app.example.com/?q=1",
		"https://app.example.com/#frag",
		"https://user:pass@app.example.com",
	} {
		t.Run(bad, func(t *testing.T) {
			setBase(t)
			t.Setenv("CORS_ORIGINS", bad)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "CORS_ORIGINS") {
				t.Fatalf("CORS_ORIGINS=%q: want validation error, got %v", bad, err)
			}
		})
	}
	setBase(t)
	t.Setenv("CORS_ORIGINS", "https://a.example.com,https://a.example.com/,https://b.example.com")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.CORSOrigins) != 2 {
		t.Fatalf("duplicate CORS origins = %v, want 2", got.CORSOrigins)
	}
}

func TestReporterScoreAndEventDLQConfig(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.ReporterScoreInterval != time.Hour || got.ReporterScoreGrace != 720*time.Hour || got.ReporterScoreDecayPerDay != 100 {
		t.Errorf("score decay defaults = %+v", got)
	}
	if got.EventDLQInterval != time.Minute || got.EventDLQMaxAttempts != 5 || got.EventDLQRetryBase != 30*time.Second {
		t.Errorf("event DLQ defaults = %+v", got)
	}

	t.Setenv("REPORTER_SCORE_INTERVAL", "15m")
	t.Setenv("REPORTER_SCORE_GRACE", "0")
	t.Setenv("REPORTER_SCORE_DECAY_PER_DAY", "25")
	t.Setenv("EVENT_DLQ_INTERVAL", "2m")
	t.Setenv("EVENT_DLQ_MAX_ATTEMPTS", "3")
	t.Setenv("EVENT_DLQ_RETRY_BASE", "5s")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.ReporterScoreInterval != 15*time.Minute || got.ReporterScoreGrace != 0 || got.ReporterScoreDecayPerDay != 25 {
		t.Errorf("score decay overrides = %+v", got)
	}
	if got.EventDLQInterval != 2*time.Minute || got.EventDLQMaxAttempts != 3 || got.EventDLQRetryBase != 5*time.Second {
		t.Errorf("event DLQ overrides = %+v", got)
	}

	for _, tc := range []struct{ key, value, want string }{
		{"REPORTER_SCORE_DECAY_PER_DAY", "-1", "REPORTER_SCORE_DECAY_PER_DAY"},
		{"EVENT_DLQ_MAX_ATTEMPTS", "0", "EVENT_DLQ_MAX_ATTEMPTS"},
		{"REPORTER_SCORE_INTERVAL", "0s", "REPORTER_SCORE_INTERVAL"},
		{"EVENT_DLQ_RETRY_BASE", "-1s", "EVENT_DLQ_RETRY_BASE"},
	} {
		setBase(t)
		t.Setenv(tc.key, tc.value)
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s=%s: err = %v, want mention of %s", tc.key, tc.value, err, tc.want)
		}
	}
}
