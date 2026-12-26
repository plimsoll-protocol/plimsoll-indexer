package store

import (
	"context"
	"fmt"
	"time"
)

// ReporterAssetCadence is the most recent reserve report one reporter has
// posted for one asset (#274).
//
// AsOf is the figure's own date, which is what the contract's `is_covered`
// freshness check and this indexer's staleness warning both measure, so it is
// what a reporting deadline is measured from. PostedAt is when that report
// reached the chain, served alongside it because the two can differ by a lot
// when a reporter back-dates a figure.
type ReporterAssetCadence struct {
	SAC      string    `json:"sac"`
	Tier     uint32    `json:"-"`
	AsOf     time.Time `json:"last_report_as_of"`
	PostedAt time.Time `json:"last_report_posted_at"`
}

// ReporterCadence returns one row per asset the reporter has reported on,
// soonest-reported first, so the first row is the one whose next report falls
// due first (#274).
//
// A reporter with no indexed reports yields an empty slice rather than an
// error: a registered reporter who has never posted is a normal state, and the
// caller distinguishes it from an unknown address itself.
func (s *Store) ReporterCadence(ctx context.Context, reporter string) ([]ReporterAssetCadence, error) {
	defer measureQuery("reporter_cadence")()
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (sac) sac, tier, as_of, posted_at
		FROM reserve_reports
		WHERE reporter = $1
		ORDER BY sac, as_of DESC, posted_ledger DESC, event_id COLLATE "C" DESC`, reporter)
	if err != nil {
		return nil, fmt.Errorf("query reporter cadence: %w", err)
	}
	defer rows.Close()
	out := []ReporterAssetCadence{}
	for rows.Next() {
		var c ReporterAssetCadence
		var tier int16
		if err := rows.Scan(&c.SAC, &tier, &c.AsOf, &c.PostedAt); err != nil {
			return nil, fmt.Errorf("scan reporter cadence: %w", err)
		}
		c.Tier = uint32(tier)
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Soonest report first, so the caller's first row is the next deadline.
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].AsOf.Before(out[j-1].AsOf); j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out, nil
}
