package api

import (
	"context"
	"math/big"
	"net/http"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type surplusFake struct {
	*fake
	rows       []store.Surplus
	err        error
	askedSAC   string
	askedLimit int
}

func (f *surplusFake) AssetSurplus(_ context.Context, sac string, limit int) ([]store.Surplus, error) {
	f.askedSAC, f.askedLimit = sac, limit
	return f.rows, f.err
}

func TestSurplusEndpoint(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	f := &surplusFake{fake: newFake(), rows: []store.Surplus{{
		SAC: sac, GroupID: "usd", CoverageBps: 12_000, FloorBps: 10_000, SurplusBps: 2_000,
		SurplusAmount: big.NewInt(200), SupplyAmount: big.NewInt(1_000), ReserveAmount: big.NewInt(1_200),
		Tier: coverage.TierAuditorSigned, AsOf: at, Ledger: 21, ClosedAt: at, EventID: "0000000021-1",
	}}}
	srv := serveReader(t, f, NetworkInfo{})

	body := get(t, srv, "/v1/assets/"+sac+"/surplus", http.StatusOK)
	if body["sac"] != sac || f.askedSAC != sac {
		t.Errorf("sac = %v, store asked for %q", body["sac"], f.askedSAC)
	}
	rows := body["surplus"].([]any)
	if len(rows) != 1 {
		t.Fatalf("surplus = %v, want one row", body["surplus"])
	}
	row := rows[0].(map[string]any)
	if row["surplus_bps"].(float64) != 2_000 || row["floor_bps"].(float64) != 10_000 {
		t.Errorf("row = %+v, want 2000 bps over a 10000 floor", row)
	}
	// Amounts are strings here, like every other amount this API serves.
	if row["surplus_amount"] != "200" || row["supply_amount"] != "1000" || row["reserve_amount"] != "1200" {
		t.Errorf("amounts = %v / %v / %v, want strings 200 / 1000 / 1200",
			row["surplus_amount"], row["supply_amount"], row["reserve_amount"])
	}
	if row["tier"] != coverage.TierName(coverage.TierAuditorSigned) {
		t.Errorf("tier = %v, want the report's tier by name", row["tier"])
	}
	if row["group_id"] != "usd" || row["event_id"] != "0000000021-1" {
		t.Errorf("provenance = group %v, event %v", row["group_id"], row["event_id"])
	}
}

func TestSurplusEndpointEmptyForAnAssetNeverInSurplus(t *testing.T) {
	srv := serveReader(t, &surplusFake{fake: newFake()}, NetworkInfo{})
	body := get(t, srv, "/v1/assets/"+sac+"/surplus", http.StatusOK)
	if list, ok := body["surplus"].([]any); !ok || len(list) != 0 {
		t.Errorf("surplus = %v, want an empty array", body["surplus"])
	}
}

func TestSurplusEndpointErrors(t *testing.T) {
	srv := serveReader(t, &surplusFake{fake: newFake()}, NetworkInfo{})
	if body := get(t, srv, "/v1/assets/nope/surplus", http.StatusBadRequest); body["code"] != codeInvalidSAC {
		t.Errorf("bad sac code = %v", body["code"])
	}
	unlisted := "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC"
	if body := get(t, srv, "/v1/assets/"+unlisted+"/surplus", http.StatusNotFound); body["code"] != codeAssetNotListed {
		t.Errorf("unlisted asset code = %v", body["code"])
	}

	plain := serveReader(t, newFake(), NetworkInfo{})
	if body := get(t, plain, "/v1/assets/"+sac+"/surplus", http.StatusNotImplemented); body["code"] != codeUnsupportedByStore {
		t.Errorf("unsupported store code = %v", body["code"])
	}
}
