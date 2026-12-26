package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReporterScoreInputsAndUpdate(t *testing.T) {
	s, url := openStore(t)
	ctx := context.Background()
	execSQL(t, url, `
		INSERT INTO reporters (address, role, name, active, updated_ledger, updated_at)
		VALUES ('GREP1', 1, 'Reporter One', true, 10, '2026-01-01T00:00:00Z'),
		       ('GONE', 1, 'Revoked', false, 10, '2026-01-01T00:00:00Z')`)
	execSQL(t, url, `
		INSERT INTO reserve_reports
		  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash)
		VALUES ('r1', 'CSAC', 1, 100, '2026-09-01T00:00:00Z', 'GREP1', 'h', 'u', 20, '2026-09-01T00:00:00Z', 'tx')`)

	inputs, err := s.ReporterScoreInputs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 1 || inputs[0].Address != "GREP1" {
		t.Fatalf("inputs = %+v, want only active GREP1", inputs)
	}
	want := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	if inputs[0].LastReportAt == nil || !inputs[0].LastReportAt.Equal(want) {
		t.Errorf("LastReportAt = %v, want %v", inputs[0].LastReportAt, want)
	}
	if inputs[0].CurrentScore != nil {
		t.Errorf("CurrentScore = %v, want nil", *inputs[0].CurrentScore)
	}

	at := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	if err := s.UpdateReporterScore(ctx, "GREP1", 625, at); err != nil {
		t.Fatal(err)
	}
	reporters, err := s.Reporters(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(reporters) != 1 || reporters[0].ReputationScore == nil || *reporters[0].ReputationScore != 625 {
		t.Fatalf("reporters = %+v, want score 625", reporters)
	}
	if err := s.UpdateReporterScore(ctx, "GONE", 0, at); !errors.Is(err, ErrNotFound) {
		t.Fatalf("inactive update err = %v, want ErrNotFound", err)
	}
}
