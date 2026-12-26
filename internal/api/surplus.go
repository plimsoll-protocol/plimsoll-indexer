package api

import (
	"context"
	"net/http"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// surplusReader is optional on Reader: a store without it answers 501.
type surplusReader interface {
	AssetSurplus(ctx context.Context, sac string, limit int) ([]store.Surplus, error)
}

// surplusJSON is one capture of excess coverage. Amounts are strings, like
// every other amount this API serves.
type surplusJSON struct {
	SurplusBps    uint32 `json:"surplus_bps"`
	SurplusAmount string `json:"surplus_amount"`
	SupplyAmount  string `json:"supply_amount"`
	ReserveAmount string `json:"reserve_amount"`
	Tier          string `json:"tier"`
	store.Surplus
}

// surplus serves an asset's excess-coverage history (#273).
//
// Each row is a point at which the asset's coverage stood above the floor its
// active groups require of it, captured when the supply snapshot or reserve
// report that produced it was indexed. It is recorded rather than computed on
// read because the figures behind it do not survive: the next supply post
// replaces them, so only a capture can answer "when, and by how much".
func (s *Server) surplus(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(surplusReader)
	if !ok {
		writeError(w, http.StatusNotImplemented, codeUnsupportedByStore, "surplus capture is not supported by the configured store")
		return
	}
	sac, ok := parseSAC(w, r)
	if !ok {
		return
	}
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	if !s.requireAsset(w, r, sac) {
		return
	}
	rows, err := reader.AssetSurplus(r.Context(), sac, limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := make([]surplusJSON, 0, len(rows))
	for _, row := range rows {
		out = append(out, surplusJSON{
			SurplusBps:    row.SurplusBps,
			SurplusAmount: row.SurplusAmount.String(),
			SupplyAmount:  row.SupplyAmount.String(),
			ReserveAmount: row.ReserveAmount.String(),
			Tier:          coverage.TierName(row.Tier),
			Surplus:       row,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"sac": sac, "surplus": out})
}
