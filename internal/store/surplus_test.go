package store

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// surplusFixture lists CA and CB, groups them under a 100% floor, and posts a
// supply snapshot for each.
func surplusFixture(t *testing.T, s *Store, at time.Time) {
	t.Helper()
	applyForTest(t, s,
		listed(t, "CA", "AAA", 1, at),
		listed(t, "CB", "BBB", 1, at),
		soroban.AssetGroupSet{
			Meta:           soroban.Meta{ID: "0000000005-1", Ledger: 5, ClosedAt: at},
			GroupID:        "usd",
			Members:        []string{"CA", "CB"},
			MinCoverageBps: 10_000,
		},
		supplyAt(t, "0000000010-1", "CA", 1_000, 10, 10, at, "hash-a"),
		supplyAt(t, "0000000011-1", "CB", 1_000, 10, 10, at, "hash-b"),
	)
}

// A report that puts an asset above its floor is captured as surplus; one that
// leaves it at or below the floor is not (#273).
func TestCaptureSurplusAboveTheFloor(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	surplusFixture(t, s, at)

	// CA: 1 200 reserves against 1 000 supply is 12 000 bps, 2 000 over the
	// floor, with 200 units beyond what the floor requires.
	applyForTest(t, s, soroban.ReservePosted{
		Meta: soroban.Meta{ID: "0000000021-1", Ledger: 21, ClosedAt: at},
		SAC:  "CA", Tier: coverage.TierAuditorSigned, Amount: big.NewInt(1_200),
		AsOf: at.Add(time.Minute), Reporter: "GREP", DocHash: "d", DocURI: "u",
	})

	rows, err := s.AssetSurplus(ctx, "CA", 10)
	if err != nil {
		t.Fatalf("asset surplus: %v", err)
	}
	if len(rows) == 0 {
		t.Fatalf("CA is 20%% over a 100%% floor and captured nothing")
	}
	got := rows[0]
	if got.CoverageBps != 12_000 || got.FloorBps != 10_000 || got.SurplusBps != 2_000 {
		t.Errorf("surplus = %d bps coverage, %d floor, %d surplus; want 12000/10000/2000",
			got.CoverageBps, got.FloorBps, got.SurplusBps)
	}
	if got.SurplusAmount.Cmp(big.NewInt(200)) != 0 {
		t.Errorf("surplus amount = %s, want 200 units beyond the floor", got.SurplusAmount)
	}
	if got.SupplyAmount.Cmp(big.NewInt(1_000)) != 0 || got.ReserveAmount.Cmp(big.NewInt(1_200)) != 0 {
		t.Errorf("captured figures = supply %s, reserves %s; want 1000 and 1200",
			got.SupplyAmount, got.ReserveAmount)
	}
	if got.GroupID != "usd" {
		t.Errorf("group_id = %q, want the group whose floor binds", got.GroupID)
	}
	if got.Tier != coverage.TierAuditorSigned {
		t.Errorf("tier = %d, want the tier of the freshest report", got.Tier)
	}
	if got.EventID != "0000000021-1" || got.Ledger != 21 {
		t.Errorf("capture = event %q at ledger %d; want the report that moved it",
			got.EventID, got.Ledger)
	}

	// CB sits exactly at the floor, which is not a surplus.
	applyForTest(t, s, soroban.ReservePosted{
		Meta: soroban.Meta{ID: "0000000030-1", Ledger: 30, ClosedAt: at},
		SAC:  "CB", Tier: coverage.TierIssuerSigned, Amount: big.NewInt(1_000),
		AsOf: at, Reporter: "GREP", DocHash: "d", DocURI: "u",
	})
	rows, err = s.AssetSurplus(ctx, "CB", 10)
	if err != nil {
		t.Fatalf("asset surplus for CB: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("CB at exactly the floor captured %+v, want nothing", rows)
	}
}

// An asset in no active group has no floor to exceed, so nothing is captured
// however well covered it is (#273).
func TestCaptureSurplusIgnoresUngroupedAssets(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	applyForTest(t, s,
		listed(t, "CZ", "ZZZ", 1, at),
		supplyAt(t, "0000000010-1", "CZ", 1_000, 10, 10, at, "hash-z"),
		soroban.ReservePosted{
			Meta: soroban.Meta{ID: "0000000020-1", Ledger: 20, ClosedAt: at},
			SAC:  "CZ", Tier: coverage.TierAuditorSigned, Amount: big.NewInt(5_000),
			AsOf: at, Reporter: "GREP", DocHash: "d", DocURI: "u",
		},
	)

	rows, err := s.AssetSurplus(ctx, "CZ", 10)
	if err != nil {
		t.Fatalf("asset surplus: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("ungrouped asset captured %+v, want nothing: it has no floor", rows)
	}
}

// Replaying a page captures nothing new: the row is keyed by the event that
// moved the asset (#273).
func TestCaptureSurplusIsIdempotentOnReplay(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	surplusFixture(t, s, at)

	posted := soroban.ReservePosted{
		Meta: soroban.Meta{ID: "0000000020-1", Ledger: 20, ClosedAt: at},
		SAC:  "CA", Tier: coverage.TierAuditorSigned, Amount: big.NewInt(1_500),
		AsOf: at, Reporter: "GREP", DocHash: "d", DocURI: "u",
	}
	applyForTest(t, s, posted)
	applyForTest(t, s, posted)
	applyForTest(t, s, posted)

	rows, err := s.AssetSurplus(ctx, "CA", 10)
	if err != nil {
		t.Fatalf("asset surplus: %v", err)
	}
	if len(rows) != 1 {
		t.Errorf("replaying one event captured %d rows, want 1: %+v", len(rows), rows)
	}
}

// The group read is the distribution view: every member's surplus under one
// policy (#273).
func TestGroupSurplusCoversEveryMember(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	surplusFixture(t, s, at)

	applyForTest(t, s,
		soroban.ReservePosted{
			Meta: soroban.Meta{ID: "0000000020-1", Ledger: 20, ClosedAt: at},
			SAC:  "CA", Tier: coverage.TierAuditorSigned, Amount: big.NewInt(1_100),
			AsOf: at, Reporter: "GREP", DocHash: "d", DocURI: "u",
		},
		soroban.ReservePosted{
			Meta: soroban.Meta{ID: "0000000021-1", Ledger: 21, ClosedAt: at},
			SAC:  "CB", Tier: coverage.TierAuditorSigned, Amount: big.NewInt(1_300),
			AsOf: at, Reporter: "GREP", DocHash: "d", DocURI: "u",
		},
	)

	rows, err := s.GroupSurplus(ctx, "usd", 10)
	if err != nil {
		t.Fatalf("group surplus: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("group surplus has %d rows, want one per member: %+v", len(rows), rows)
	}
	byAsset := map[string]uint32{}
	for _, r := range rows {
		byAsset[r.SAC] = r.SurplusBps
	}
	if byAsset["CA"] != 1_000 || byAsset["CB"] != 3_000 {
		t.Errorf("group surplus = %v, want CA at 1000 bps and CB at 3000", byAsset)
	}
}

// A removed group takes its floor with it, so a former member stops being
// measured against it (#273, following #272).
func TestCaptureSurplusStopsAfterGroupRemoval(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	surplusFixture(t, s, at)

	applyForTest(t, s, soroban.AssetGroupRemoved{
		Meta:    soroban.Meta{ID: "0000000015-1", Ledger: 15, ClosedAt: at},
		GroupID: "usd",
	})
	applyForTest(t, s, soroban.ReservePosted{
		Meta: soroban.Meta{ID: "0000000020-1", Ledger: 20, ClosedAt: at},
		SAC:  "CA", Tier: coverage.TierAuditorSigned, Amount: big.NewInt(2_000),
		AsOf: at, Reporter: "GREP", DocHash: "d", DocURI: "u",
	})

	rows, err := s.AssetSurplus(ctx, "CA", 10)
	if err != nil {
		t.Fatalf("asset surplus: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("captured %+v after the group was removed, want nothing", rows)
	}
}
