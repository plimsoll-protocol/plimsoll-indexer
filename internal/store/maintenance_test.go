package store

import (
	"context"
	"testing"
)

func TestVacuumAndAnalyze(t *testing.T) {
	db, _, _ := openStore(t)
	ctx := context.Background()

	if err := db.VacuumAll(ctx); err != nil {
		t.Fatalf("VacuumAll: %v", err)
	}
	if err := db.Analyze(ctx); err != nil {
		t.Fatalf("Analyze: %v", err)
	}
}
