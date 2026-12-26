package api

import (
	"context"
	"net/http"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// floorReader is optional on Reader: a store without it answers 501.
type floorReader interface {
	AssetCoverageFloor(ctx context.Context, sac string) ([]store.AssetFloorGroup, error)
}

type floorJSON struct {
	SAC string `json:"sac"`
	// FloorBps is the strictest minimum coverage any active group requires of
	// this asset, or null when no active group names it.
	FloorBps *uint32 `json:"floor_bps"`
	// CoverageBps is the asset's current coverage, null until it has both a
	// supply snapshot and a qualifying report.
	CoverageBps *uint32 `json:"coverage_bps"`
	// MeetsFloor is null when either figure is unknown: an asset with no
	// configured floor is not failing one, and an asset with no coverage
	// figure is not yet known to be.
	MeetsFloor *bool                   `json:"meets_floor"`
	Groups     []store.AssetFloorGroup `json:"groups"`
}

// floor serves the coverage floor configured for one asset (#272).
//
// The floor comes from the asset groups the coverage ledger has put the asset
// in: each active group's policy carries a `min_coverage_bps`, and an asset in
// several groups has to satisfy all of them, so the strictest one is the
// asset's floor. The groups it came from are served alongside it, because
// "which policy is binding" is the question an operator asks next.
func (s *Server) floor(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(floorReader)
	if !ok {
		writeError(w, http.StatusNotImplemented, codeUnsupportedByStore, "asset groups are not supported by the configured store")
		return
	}
	sac, ok := parseSAC(w, r)
	if !ok {
		return
	}
	if !s.requireAsset(w, r, sac) {
		return
	}
	groups, err := reader.AssetCoverageFloor(r.Context(), sac)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	// `groups` is always an array in the response, never null, whatever the
	// store returns for an asset in no group.
	if groups == nil {
		groups = []store.AssetFloorGroup{}
	}
	out := floorJSON{SAC: sac, Groups: groups}
	if len(groups) > 0 {
		// AssetCoverageFloor orders strictest first.
		floor := groups[0].MinCoverageBps
		out.FloorBps = &floor
	}

	sp, err := s.Store.LatestSupply(r.Context(), sac)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	reports, err := s.Store.LatestReports(r.Context(), sac)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if res := coverage.Compute(sp, reports, coverage.TierTranscribed); res != nil {
		bps := res.Bps
		out.CoverageBps = &bps
		if out.FloorBps != nil {
			meets := bps >= *out.FloorBps
			out.MeetsFloor = &meets
		}
	}
	writeJSON(w, http.StatusOK, out)
}
