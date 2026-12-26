package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type fakeDLQStore struct {
	entries    []store.EventDLQEntry
	resolved   map[string]any
	retired    map[string]bool
	failures   map[string]store.EventDLQEntry
	failNext   map[string]time.Time
	failDead   map[string]bool
	dueErr     error
	recordErr  error
	dueNow     time.Time
	dueLimit   int
	resolvedID []string
}

func (f *fakeDLQStore) DueEventDLQ(_ context.Context, now time.Time, limit int) ([]store.EventDLQEntry, error) {
	f.dueNow, f.dueLimit = now, limit
	return f.entries, f.dueErr
}

func (f *fakeDLQStore) ResolveEventDLQ(_ context.Context, eventID string, ev any) (bool, error) {
	if f.resolved == nil {
		f.resolved = map[string]any{}
		f.retired = map[string]bool{}
	}
	f.resolvedID = append(f.resolvedID, eventID)
	if ev == nil {
		f.retired[eventID] = true
		return false, nil
	}
	f.resolved[eventID] = ev
	return true, nil
}

func (f *fakeDLQStore) RecordEventDLQFailure(_ context.Context, eventID, lastError string, attempts int, nextRetryAt time.Time, deadAt *time.Time) error {
	if f.recordErr != nil {
		return f.recordErr
	}
	if f.failures == nil {
		f.failures = map[string]store.EventDLQEntry{}
		f.failNext = map[string]time.Time{}
		f.failDead = map[string]bool{}
	}
	f.failures[eventID] = store.EventDLQEntry{LastError: lastError, Attempts: attempts}
	f.failNext[eventID] = nextRetryAt
	f.failDead[eventID] = deadAt != nil
	return nil
}

func TestEventDLQRetrierRetriesDueEvents(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	valid := soroban.NewRawEvent(supplyPostedPage(t)[0])
	gone := valid
	gone.ID = "gone"
	gone.TopicXDR = append([]string(nil), valid.TopicXDR...)
	gone.TopicXDR[0] = b64(t, symVal(t, "admin_transferred"))
	entries := []store.EventDLQEntry{
		{ID: 1, Event: valid, Attempts: 1},
		{ID: 2, Event: soroban.RawEvent{ID: "bad", TopicXDR: []string{"not-xdr"}}, Attempts: 1},
		{ID: 3, Event: gone, Attempts: 1},
	}
	fake := &fakeDLQStore{entries: entries}
	r := &EventDLQRetrier{
		Store:       fake,
		Filter:      soroban.EventFilter{},
		MaxAttempts: 5,
		BaseBackoff: 30 * time.Second,
		Log:         testLogger(),
		Now:         func() time.Time { return now },
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := fake.resolved[""+valid.ID]; !ok {
		t.Errorf("valid event was not resolved: %v", fake.resolved)
	}
	if _, ok := fake.retired["gone"]; !ok {
		t.Errorf("filtered-out event was not retired: retired=%v resolved=%v", fake.retired, fake.resolved)
	}
	if got := fake.failures["bad"].Attempts; got != 2 {
		t.Errorf("bad event attempts = %d, want 2", got)
	}
	if got := fake.failNext["bad"]; !got.Equal(now.Add(30 * time.Second)) {
		t.Errorf("bad event retry at %v, want %v", got, now.Add(30*time.Second))
	}
	if fake.failDead["bad"] {
		t.Error("bad event should not be dead on its second attempt")
	}
}

func TestEventDLQRetrierMarksDeadAfterMaxAttempts(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	fake := &fakeDLQStore{entries: []store.EventDLQEntry{
		{ID: 1, Event: soroban.RawEvent{ID: "bad", TopicXDR: []string{"not-xdr"}}, Attempts: 4},
	}}
	r := &EventDLQRetrier{
		Store:       fake,
		MaxAttempts: 5,
		BaseBackoff: time.Second,
		Log:         testLogger(),
		Now:         func() time.Time { return now },
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := fake.failures["bad"].Attempts; got != 5 {
		t.Errorf("attempts = %d, want 5", got)
	}
	if !fake.failDead["bad"] {
		t.Error("event should be dead after the fifth attempt")
	}
}

func TestEventDLQRetrierBackoffGrowsAndCaps(t *testing.T) {
	r := &EventDLQRetrier{BaseBackoff: time.Second}
	if got := r.backoff(1); got != time.Second {
		t.Errorf("backoff(1) = %v", got)
	}
	if got := r.backoff(3); got != 4*time.Second {
		t.Errorf("backoff(3) = %v", got)
	}
	if got := r.backoff(50); got != eventDLQMaxBackoff {
		t.Errorf("backoff(50) = %v, want cap", got)
	}
}

func TestEventDLQRetrierReturnsStoreError(t *testing.T) {
	r := &EventDLQRetrier{
		Store: &fakeDLQStore{dueErr: errors.New("db down")},
		Log:   testLogger(),
	}
	if err := r.Run(context.Background()); err == nil {
		t.Fatal("want store error")
	}
}
