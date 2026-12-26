package store

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func TestApplyDisputeBonds(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	asOf := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	lockedAt := time.Date(2026, 10, 2, 3, 0, 0, 0, time.UTC)
	releasedAt := lockedAt.Add(time.Hour)

	locked := soroban.BondLocked{
		Meta:     soroban.Meta{ID: "bond-lock-1", Ledger: 118, ClosedAt: lockedAt, TxHash: "tx-lock"},
		SAC:      "CSAC1",
		AsOf:     asOf,
		Disputer: "GDISPUTER",
		Amount:   big.NewInt(100_0000000),
	}
	if err := s.ApplyEvents(ctx, "test", "c1", 118, nil, []any{locked}); err != nil {
		t.Fatal(err)
	}
	// Replaying the same lock event must not create a second bond.
	if err := s.ApplyEvents(ctx, "test", "c1", 118, nil, []any{locked}); err != nil {
		t.Fatal(err)
	}
	bonds, err := s.DisputeBonds(ctx, "CSAC1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(bonds) != 1 || bonds[0].Status != "locked" || bonds[0].Amount != "1000000000" {
		t.Fatalf("bonds after lock = %+v", bonds)
	}
	if bonds[0].ReleasedEventID != "" {
		t.Fatalf("unexpected release on locked bond: %+v", bonds[0])
	}

	released := soroban.BondReleased{
		Meta:      soroban.Meta{ID: "bond-release-1", Ledger: 120, ClosedAt: releasedAt, TxHash: "tx-release"},
		SAC:       "CSAC1",
		AsOf:      asOf,
		Disputer:  "GDISPUTER",
		Amount:    big.NewInt(100_0000000),
		Forfeited: true,
	}
	if err := s.ApplyEvents(ctx, "test", "c2", 120, nil, []any{released}); err != nil {
		t.Fatal(err)
	}
	bonds, err = s.DisputeBonds(ctx, "CSAC1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(bonds) != 1 || bonds[0].Status != "forfeited" {
		t.Fatalf("bonds after release = %+v", bonds)
	}
	if bonds[0].ReleasedEventID != "bond-release-1" || bonds[0].ReleasedAmount == nil || *bonds[0].ReleasedAmount != "0" {
		t.Fatalf("release fields = %+v", bonds[0])
	}
	if bonds[0].ReleasedLedger == nil || *bonds[0].ReleasedLedger != 120 {
		t.Fatalf("released ledger = %v", bonds[0].ReleasedLedger)
	}
}
