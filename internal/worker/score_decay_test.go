package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

func TestDecayedScore(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	const maxScore int32 = 1000
	grace := 30 * 24 * time.Hour

	cases := []struct {
		name         string
		lastActivity time.Time
		grace        time.Duration
		perDay       int64
		want         int32
	}{
		{"fresh", now.Add(-24 * time.Hour), grace, 100, maxScore},
		{"at grace boundary", now.Add(-grace), grace, 100, maxScore},
		{"one full day dark", now.Add(-grace - 24*time.Hour), grace, 100, 900},
		{"partial day ignored", now.Add(-grace - 36*time.Hour), grace, 100, 900},
		{"floors at zero", now.Add(-grace - 20*24*time.Hour), grace, 100, 0},
		{"zero grace", now.Add(-48 * time.Hour), 0, 100, 800},
		{"decay disabled", now.Add(-1000 * time.Hour), grace, 0, maxScore},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DecayedScore(now, tc.lastActivity, tc.grace, maxScore, tc.perDay); got != tc.want {
				t.Fatalf("score = %d, want %d", got, tc.want)
			}
		})
	}
}

type fakeScoreStore struct {
	inputs  []store.ReporterScoreInput
	updates map[string]int32
	at      map[string]time.Time
	err     error
}

func (f *fakeScoreStore) ReporterScoreInputs(context.Context) ([]store.ReporterScoreInput, error) {
	return f.inputs, f.err
}

func (f *fakeScoreStore) UpdateReporterScore(_ context.Context, address string, score int32, at time.Time) error {
	if f.updates == nil {
		f.updates = map[string]int32{}
		f.at = map[string]time.Time{}
	}
	f.updates[address] = score
	f.at[address] = at
	return nil
}

func TestReporterScoreDecayUpdatesDarkReporters(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	old := int32(1000)
	fresh := int32(1000)
	store := &fakeScoreStore{inputs: []store.ReporterScoreInput{
		{Address: "GDARK", LastReportAt: ptrTime(now.Add(-40 * 24 * time.Hour)), UpdatedAt: now.Add(-100 * 24 * time.Hour), CurrentScore: &old},
		{Address: "GFRESH", LastReportAt: ptrTime(now.Add(-time.Hour)), UpdatedAt: now.Add(-100 * 24 * time.Hour), CurrentScore: &fresh},
		{Address: "GNEVER", UpdatedAt: now.Add(-35 * 24 * time.Hour)},
	}}
	d := &ReporterScoreDecay{
		Store:       store,
		Grace:       30 * 24 * time.Hour,
		DecayPerDay: 100,
		Log:         testLogger(),
		Now:         func() time.Time { return now },
	}
	if err := d.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := store.updates["GDARK"]; got != 0 {
		t.Errorf("GDARK score = %d, want 0", got)
	}
	if got := store.updates["GNEVER"]; got != 500 {
		t.Errorf("GNEVER score = %d, want 500", got)
	}
	if _, ok := store.updates["GFRESH"]; ok {
		t.Errorf("fresh reporter was updated to %d", store.updates["GFRESH"])
	}
	if got := store.at["GDARK"]; !got.Equal(now) {
		t.Errorf("update time = %v, want %v", got, now)
	}
}

func TestReporterScoreDecayReturnsStoreError(t *testing.T) {
	d := &ReporterScoreDecay{
		Store: &fakeScoreStore{err: errors.New("database down")},
		Log:   testLogger(),
	}
	if err := d.Run(context.Background()); err == nil {
		t.Fatal("want store error")
	}
}

func ptrTime(t time.Time) *time.Time { return &t }
