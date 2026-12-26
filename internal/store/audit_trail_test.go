package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

func TestAuditTrailRecordsAdministrativeMutations(t *testing.T) {
	s, _ := openStore(t)
	ctx := WithAuditActor(context.Background(), "admin-1")

	if _, err := s.CreateAPIKey(ctx, "key-hash"); err != nil {
		t.Fatalf("create API key: %v", err)
	}
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO reporters (address, role, name, active, updated_ledger, updated_at)
		VALUES ('GALICE', 1, 'Alice', true, 1, now())`); err != nil {
		t.Fatalf("seed reporter: %v", err)
	}
	until := time.Now().UTC().Add(time.Hour)
	if err := s.SuspendReporter(ctx, "GALICE", until); err != nil {
		t.Fatalf("suspend reporter: %v", err)
	}
	w, err := s.CreateWebhook(ctx, "https://example.example/hook", "secret-hash", []byte{1, 2, 3}, "owner-key")
	if err != nil {
		t.Fatalf("create webhook: %v", err)
	}
	if err := s.DeleteWebhook(ctx, w.ID, "owner-key", false); err != nil {
		t.Fatalf("delete webhook: %v", err)
	}

	entries, err := s.ListAuditTrail(ctx, AuditFilter{Limit: 100})
	if err != nil {
		t.Fatalf("list audit trail: %v", err)
	}
	want := []struct{ action, entityType, entityID string }{
		{"webhook.delete", "webhook", "1"},
		{"webhook.create", "webhook", "1"},
		{"reporter.suspend", "reporter", "GALICE"},
		{"api_key.create", "api_key", "1"},
	}
	if len(entries) != len(want) {
		t.Fatalf("got %d audit entries, want %d: %+v", len(entries), len(want), entries)
	}
	for i, w := range want {
		got := entries[i]
		if got.Action != w.action || got.EntityType != w.entityType || got.EntityID != w.entityID {
			t.Fatalf("entry %d = %+v, want action=%s entity=%s/%s", i, got, w.action, w.entityType, w.entityID)
		}
		if got.Actor != "admin-1" {
			t.Fatalf("entry %d actor = %q, want admin-1", i, got.Actor)
		}
		if got.OccurredAt.Location() != time.UTC {
			t.Fatalf("entry %d occurred_at is not UTC: %v", i, got.OccurredAt)
		}
		var details map[string]any
		if err := json.Unmarshal(got.Details, &details); err != nil {
			t.Fatalf("entry %d details is not JSON: %v", i, err)
		}
	}
	filtered, err := s.ListAuditTrail(ctx, AuditFilter{Action: "webhook.create"})
	if err != nil {
		t.Fatalf("list filtered audit trail: %v", err)
	}
	if len(filtered) != 1 || filtered[0].Action != "webhook.create" {
		t.Fatalf("filtered entries = %+v", filtered)
	}

	older, err := s.ListAuditTrail(ctx, AuditFilter{AfterID: entries[1].ID})
	if err != nil {
		t.Fatalf("list older audit trail: %v", err)
	}
	if len(older) != 2 || older[0].Action != "reporter.suspend" || older[1].Action != "api_key.create" {
		t.Fatalf("entries after id %d = %+v", entries[1].ID, older)
	}
}

func TestAuditTrailRecordsCoverageWebhookMutations(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	wh, err := s.CreateCoverageWebhook(ctx, coverage.Webhook{URL: "https://example.example/coverage", SAC: "CSAC", MinBps: 9000, MinTier: 1})
	if err != nil {
		t.Fatalf("create coverage webhook: %v", err)
	}
	if err := s.DeleteCoverageWebhook(ctx, wh.ID); err != nil {
		t.Fatalf("delete coverage webhook: %v", err)
	}
	entries, err := s.ListAuditTrail(ctx, AuditFilter{EntityType: "coverage_webhook"})
	if err != nil {
		t.Fatalf("list audit trail: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("got %d coverage webhook audit entries, want 2", len(entries))
	}
	if entries[0].Action != "coverage_webhook.delete" || entries[1].Action != "coverage_webhook.create" {
		t.Fatalf("unexpected coverage webhook audit entries: %+v", entries)
	}
	if entries[0].Actor != "system" || entries[1].Actor != "system" {
		t.Fatalf("default actor = %q/%q, want system", entries[0].Actor, entries[1].Actor)
	}
}
