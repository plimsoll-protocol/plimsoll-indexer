package store

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// report builds a reserve report by a named reporter, which reportAt does not
// allow because it fixes the reporter.
func report(id, sac, reporter string, tier uint32, asOf time.Time, posted uint32) soroban.ReservePosted {
	return soroban.ReservePosted{
		Meta:     soroban.Meta{ID: id, Ledger: posted, ClosedAt: asOf.UTC()},
		SAC:      sac,
		Tier:     tier,
		Amount:   big.NewInt(1_000),
		AsOf:     asOf.UTC(),
		Reporter: reporter,
		DocHash:  "doc-hash",
		DocURI:   "https://example.org/report",
	}
}

// ReporterCadence returns the latest report per asset for one reporter,
// soonest-reported first, so the caller's first row is the next deadline
// (#274).
func TestReporterCadence(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	applyForTest(t, s,
		listed(t, "CA", "AAA", 1, base),
		listed(t, "CB", "BBB", 1, base),
		listed(t, "CC", "CCC", 1, base),
		// Two reports for CA by the same reporter: only the newest counts.
		report("0000000010-1", "CA", "GONE", coverage.TierTranscribed, base.Add(-40*24*time.Hour), 10),
		report("0000000020-1", "CA", "GONE", coverage.TierIssuerSigned, base.Add(-20*24*time.Hour), 20),
		// CB was reported longer ago, so its deadline comes first.
		report("0000000030-1", "CB", "GONE", coverage.TierAuditorSigned, base.Add(-31*24*time.Hour), 30),
		// Another reporter's report must not show up in GONE's cadence.
		report("0000000040-1", "CC", "GTWO", coverage.TierIssuerSigned, base.Add(-1*24*time.Hour), 40),
	)

	rows, err := s.ReporterCadence(ctx, "GONE")
	if err != nil {
		t.Fatalf("cadence: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("GONE covers %d assets, want 2 (one row per asset): %+v", len(rows), rows)
	}
	// Soonest-reported first: CB at 31 days, then CA at 20.
	if rows[0].SAC != "CB" || !rows[0].AsOf.Equal(base.Add(-31*24*time.Hour)) {
		t.Errorf("first row = %+v, want CB reported 31 days ago", rows[0])
	}
	if rows[0].Tier != coverage.TierAuditorSigned {
		t.Errorf("CB tier = %d, want auditor_signed", rows[0].Tier)
	}
	// CA's older report is superseded by the newer one, tier included.
	if rows[1].SAC != "CA" || !rows[1].AsOf.Equal(base.Add(-20*24*time.Hour)) {
		t.Errorf("second row = %+v, want CA reported 20 days ago", rows[1])
	}
	if rows[1].Tier != coverage.TierIssuerSigned {
		t.Errorf("CA tier = %d, want the newest report's tier", rows[1].Tier)
	}
	if rows[1].PostedAt.IsZero() {
		t.Errorf("CA posted_at is zero; want the ledger close time of the report")
	}

	// The other reporter sees only their own asset.
	rows, err = s.ReporterCadence(ctx, "GTWO")
	if err != nil {
		t.Fatalf("cadence for the second reporter: %v", err)
	}
	if len(rows) != 1 || rows[0].SAC != "CC" {
		t.Errorf("GTWO cadence = %+v, want only CC", rows)
	}

	// A reporter with nothing indexed is empty, not an error: a registered
	// reporter who has never posted is a normal state.
	rows, err = s.ReporterCadence(ctx, "GNOBODY")
	if err != nil {
		t.Fatalf("cadence for a reporter with no reports: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("unknown reporter cadence = %+v, want empty", rows)
	}
}
