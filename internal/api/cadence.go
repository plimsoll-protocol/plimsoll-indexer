package api

import (
	"context"
	"net/http"
	"time"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// cadenceReader is optional on Reader: a store without it answers 501.
type cadenceReader interface {
	ReporterCadence(ctx context.Context, reporter string) ([]store.ReporterAssetCadence, error)
}

// cadenceAssetJSON is one asset the reporter covers and when its next report
// falls due.
type cadenceAssetJSON struct {
	// Tier is the tier of the asset's most recent report by this reporter.
	Tier string `json:"tier"`
	// DueAt is null when no interval is configured.
	DueAt   *time.Time `json:"due_at"`
	Overdue bool       `json:"overdue"`
	// OverdueBySeconds is null unless the report is overdue.
	OverdueBySeconds *int64 `json:"overdue_by_seconds"`
	store.ReporterAssetCadence
}

type cadenceJSON struct {
	Address string `json:"address"`
	// IntervalSeconds is REPORTER_STALE_THRESHOLD: how old a reporter's
	// latest report for an asset may be before it counts as stale. Null when
	// the check is disabled, in which case nothing is ever due.
	IntervalSeconds *int64 `json:"interval_seconds"`
	// NextDueAt is the soonest deadline across the reporter's assets, null
	// when there is no interval or the reporter has posted nothing.
	NextDueAt *time.Time `json:"next_due_at"`
	// NextDueSAC is the asset that deadline belongs to.
	NextDueSAC *string `json:"next_due_sac"`
	// Overdue is true when at least one asset is past its deadline.
	Overdue      bool               `json:"overdue"`
	OverdueCount int                `json:"overdue_count"`
	AsOf         time.Time          `json:"as_of"`
	Assets       []cadenceAssetJSON `json:"assets"`
}

// cadence serves a reporter's reporting deadlines (#274).
//
// A reporter keeps an asset's coverage alive by posting a reserve figure at
// least as often as REPORTER_STALE_THRESHOLD; past that the figure goes stale
// and the asset stops counting as covered however large the reserve is. This
// endpoint turns that threshold into the dates it implies: the next deadline
// per asset, which of them have passed, and the soonest one overall — which
// is what a reporter's own scheduler needs in order to post before, rather
// than after, their assets drop out of coverage.
//
// Deadlines run from each report's `as_of`, the figure's own date, because
// that is the timestamp the contract's freshness check and this indexer's
// staleness warning both measure. A reporter who posts a back-dated figure is
// therefore due again sooner, which is the point.
func (s *Server) cadence(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(cadenceReader)
	if !ok {
		writeError(w, http.StatusNotImplemented, codeUnsupportedByStore, "reporter cadence is not supported by the configured store")
		return
	}
	address := r.PathValue("address")
	if !strkey.IsValidEd25519PublicKey(address) && !strkey.IsValidContractAddress(address) {
		writeError(w, http.StatusBadRequest, codeInvalidReporterAddress, "address must be an account or contract strkey")
		return
	}
	if !s.requireReporter(w, r, address) {
		return
	}
	rows, err := reader.ReporterCadence(r.Context(), address)
	if err != nil {
		s.fail(w, r, err)
		return
	}

	now := s.Now()
	out := cadenceJSON{Address: address, AsOf: now, Assets: []cadenceAssetJSON{}}
	if s.ReporterInterval > 0 {
		secs := int64(s.ReporterInterval / time.Second)
		out.IntervalSeconds = &secs
	}
	for _, row := range rows {
		asset := cadenceAssetJSON{Tier: coverage.TierName(row.Tier), ReporterAssetCadence: row}
		if s.ReporterInterval > 0 {
			due := row.AsOf.Add(s.ReporterInterval)
			asset.DueAt = &due
			if now.After(due) {
				asset.Overdue = true
				over := int64(now.Sub(due) / time.Second)
				asset.OverdueBySeconds = &over
				out.OverdueCount++
			}
			// ReporterCadence orders soonest-reported first, so the first
			// row carries the soonest deadline.
			if out.NextDueAt == nil {
				sac := row.SAC
				out.NextDueAt = &due
				out.NextDueSAC = &sac
			}
		}
		out.Assets = append(out.Assets, asset)
	}
	out.Overdue = out.OverdueCount > 0
	writeJSON(w, http.StatusOK, out)
}

// requireReporter answers 404 unless the address is an indexed reporter,
// revoked ones included: a revoked reporter's deadlines are still a fair
// question to ask about, and silently returning an empty body for an address
// that was never a reporter would hide a typo.
func (s *Server) requireReporter(w http.ResponseWriter, r *http.Request, address string) bool {
	list, err := s.Store.Reporters(r.Context(), true)
	if err != nil {
		s.fail(w, r, err)
		return false
	}
	for _, rep := range list {
		if rep.Address == address {
			return true
		}
	}
	writeError(w, http.StatusNotFound, codeReporterNotFound, "reporter not found")
	return false
}
