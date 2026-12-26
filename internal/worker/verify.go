package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// VerifyLedgerHeight cross-checks the indexed ledger height against Horizon.
func VerifyLedgerHeight(ctx context.Context, client *http.Client, horizonURL string, indexedLedger uint32) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, horizonURL+"/ledgers?order=desc&limit=1", nil)
	if err != nil {
		return fmt.Errorf("create horizon request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("do horizon request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("horizon returned status %d", resp.StatusCode)
	}
	var result struct {
		Embedded struct {
			Records []struct {
				Sequence uint32 `json:"sequence"`
			} `json:"records"`
		} `json:"_embedded"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return fmt.Errorf("decode horizon response: %w", err)
	}
	if len(result.Embedded.Records) == 0 {
		return fmt.Errorf("no ledgers returned from horizon")
	}
	horizonLedger := result.Embedded.Records[0].Sequence
	if indexedLedger > horizonLedger {
		return fmt.Errorf("indexed ledger %d exceeds horizon ledger %d", indexedLedger, horizonLedger)
	}
	return nil
}
