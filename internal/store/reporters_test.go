package store

import (
	"context"
	"testing"
)

func TestEncryptedReporterMetadata(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	_, err := s.pool.Exec(ctx, `INSERT INTO reporters (address, role, name, active, updated_ledger, updated_at)
VALUES ('GABC123', 1, 'Test', true, 1, now())`)
	if err != nil {
		t.Fatalf("insert test reporter: %v", err)
	}

	secretPayload := []byte("encrypted-sensitive-data")
	err = s.UpdateReporterMetadataEncrypted(ctx, "GABC123", secretPayload)
	if err != nil {
		t.Fatalf("UpdateReporterMetadataEncrypted: %v", err)
	}

	got, err := s.GetReporterEncryptedMetadata(ctx, "GABC123")
	if err != nil {
		t.Fatalf("GetReporterEncryptedMetadata: %v", err)
	}

	if string(got) != string(secretPayload) {
		t.Errorf("got %q, want %q", got, secretPayload)
	}
}
