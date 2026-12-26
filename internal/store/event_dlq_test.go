package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func TestEventDLQLifecycle(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	raw := soroban.RawEvent{
		ID:       "bad-event",
		Contract: "CLEDGER",
		Ledger:   100,
		ClosedAt: now,
		TxHash:   "tx-bad",
		TopicXDR: []string{"AAAA"},
		ValueXDR: "not-xdr",
	}
	failed := soroban.FailedEvent{
		Meta:  soroban.Meta{ID: raw.ID, Ledger: raw.Ledger, ClosedAt: raw.ClosedAt, TxHash: raw.TxHash, Contract: raw.Contract},
		Raw:   raw,
		Error: "decode event: bad value",
	}
	if err := s.ApplyEvents(ctx, "test", "c1", 100, []soroban.RawEvent{raw}, []any{failed}); err != nil {
		t.Fatal(err)
	}
	entry, found, err := s.GetEventDLQ(ctx, "bad-event")
	if err != nil || !found {
		t.Fatalf("GetEventDLQ found=%v err=%v", found, err)
	}
	if entry.Attempts != 1 || entry.LastError != "decode event: bad value" || entry.Event.Ledger != 100 {
		t.Fatalf("entry = %+v", entry)
	}
	// A freshly dead-lettered row defaults next_retry_at to the wall-clock
	// now() of its insert, so it is due immediately. Ask relative to the real
	// clock rather than the fixed event time, which would otherwise drift out
	// of the due window as real time passes this file's hardcoded date.
	due, err := s.DueEventDLQ(ctx, time.Now().Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 1 || due[0].Event.ID != "bad-event" {
		t.Fatalf("due = %+v", due)
	}
	deadAt := now.Add(time.Hour)
	if err := s.RecordEventDLQFailure(ctx, "bad-event", "still bad", 2, now.Add(time.Minute), nil); err != nil {
		t.Fatal(err)
	}
	entry, _, _ = s.GetEventDLQ(ctx, "bad-event")
	if entry.Attempts != 2 || entry.LastError != "still bad" {
		t.Fatalf("after failure = %+v", entry)
	}
	if err := s.RecordEventDLQFailure(ctx, "missing", "x", 2, deadAt, &deadAt); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing record err = %v", err)
	}

	// Resolving applies the typed event and removes the DLQ row.
	ev := soroban.ReporterSet{
		Meta:     soroban.Meta{ID: "good-event", Ledger: 101, ClosedAt: now, TxHash: "tx-good"},
		Reporter: "GREP",
		Role:     1,
		Name:     "Reporter",
	}
	inserted, err := s.ResolveEventDLQ(ctx, "bad-event", ev)
	if err != nil {
		t.Fatal(err)
	}
	if !inserted {
		t.Error("resolved event was not inserted")
	}
	if _, found, err := s.GetEventDLQ(ctx, "bad-event"); err != nil || found {
		t.Fatalf("DLQ row still present: found=%v err=%v", found, err)
	}
	reporters, err := s.Reporters(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(reporters) != 1 || reporters[0].Address != "GREP" {
		t.Fatalf("reporters = %+v", reporters)
	}
}
