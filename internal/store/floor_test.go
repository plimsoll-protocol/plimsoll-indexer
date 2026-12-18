package store

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// An asset's floor is the strictest policy among the active groups that name
// it; a removed group requires nothing of its former members (#272).
func TestAssetCoverageFloor(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	meta := func(id string, ledger uint32) soroban.Meta {
		return soroban.Meta{ID: id, Ledger: ledger, ClosedAt: at}
	}

	applyForTest(t, s,
		soroban.AssetGroupSet{Meta: meta("0000000010-1", 10), GroupID: "loose",
			Members: []string{"CA", "CB"}, MinCoverageBps: 9_000},
		soroban.AssetGroupSet{Meta: meta("0000000020-1", 20), GroupID: "strict",
			Members: []string{"CA"}, MinCoverageBps: 10_500},
		soroban.AssetGroupSet{Meta: meta("0000000030-1", 30), GroupID: "strictest",
			Members: []string{"CC"}, MinCoverageBps: math.MaxUint32},
	)

	// CA is in two groups and has to satisfy both, so the strictest leads.
	groups, err := s.AssetCoverageFloor(ctx, "CA")
	if err != nil {
		t.Fatalf("floor for CA: %v", err)
	}
	if len(groups) != 2 {
		t.Fatalf("CA is in %d groups, want 2: %+v", len(groups), groups)
	}
	if groups[0].GroupID != "strict" || groups[0].MinCoverageBps != 10_500 {
		t.Errorf("strictest group = %+v, want strict at 10500 bps first", groups[0])
	}
	if groups[1].GroupID != "loose" || groups[1].MinCoverageBps != 9_000 {
		t.Errorf("second group = %+v, want loose at 9000 bps", groups[1])
	}
	if groups[0].UpdatedLedger != 20 || !groups[0].UpdatedAt.Equal(at) {
		t.Errorf("group provenance = ledger %d at %v, want 20 at %v",
			groups[0].UpdatedLedger, groups[0].UpdatedAt, at)
	}

	// The contract's u32 maximum survives the BIGINT round trip.
	groups, err = s.AssetCoverageFloor(ctx, "CC")
	if err != nil {
		t.Fatalf("floor for CC: %v", err)
	}
	if len(groups) != 1 || groups[0].MinCoverageBps != math.MaxUint32 {
		t.Errorf("CC floor = %+v, want one group at u32 max", groups)
	}

	// An asset in no group has no floor, which is not an error.
	groups, err = s.AssetCoverageFloor(ctx, "CZ")
	if err != nil {
		t.Fatalf("floor for an ungrouped asset: %v", err)
	}
	if len(groups) != 0 {
		t.Errorf("ungrouped asset = %+v, want no groups", groups)
	}

	// Removing a group drops its members, so CB keeps nothing from it. The
	// row survives the removal, which is exactly why `active` is filtered on.
	applyForTest(t, s, soroban.AssetGroupRemoved{Meta: meta("0000000040-1", 40), GroupID: "loose"})
	for _, sac := range []string{"CA", "CB"} {
		groups, err = s.AssetCoverageFloor(ctx, sac)
		if err != nil {
			t.Fatalf("floor for %s after removal: %v", sac, err)
		}
		for _, g := range groups {
			if g.GroupID == "loose" {
				t.Errorf("%s still bound by the removed group: %+v", sac, groups)
			}
		}
	}
	if groups, _ = s.AssetCoverageFloor(ctx, "CA"); len(groups) != 1 || groups[0].GroupID != "strict" {
		t.Errorf("CA floor after removal = %+v, want only strict", groups)
	}
}
