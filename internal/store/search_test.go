package store

import (
	"context"
	"testing"
)

func TestFullTextSearch(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}
	s, _ := openStore(t)
	ctx := context.Background()

	// Insert dummy asset and reporter to test search queries
	_, err := s.pool.Exec(ctx, `INSERT INTO assets (code, issuer, sac, ledger, tx_hash) VALUES ('USDC', 'GISSUER...', 'GSAC...', 100, 'hash1') ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("insert asset: %v", err)
	}

	_, err = s.pool.Exec(ctx, `INSERT INTO reporters (sym, reporter, role, name, ledger, tx_hash) VALUES ('USDC', 'GREPORTER...', 1, 'ACME Trust', 100, 'hash2') ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("insert reporter: %v", err)
	}

	assets, err := s.SearchAssetsFullText(ctx, "USDC", 10)
	if err != nil {
		t.Fatalf("SearchAssetsFullText: %v", err)
	}
	if len(assets) == 0 || assets[0].Code != "USDC" {
		t.Errorf("SearchAssetsFullText returned %v, want USDC asset", assets)
	}

	reporters, err := s.SearchReporters(ctx, "ACME", 10)
	if err != nil {
		t.Fatalf("SearchReporters: %v", err)
	}
	if len(reporters) == 0 || reporters[0].Name != "ACME Trust" {
		t.Errorf("SearchReporters returned %v, want ACME Trust reporter", reporters)
	}
}
