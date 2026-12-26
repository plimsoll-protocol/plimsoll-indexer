package store

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// Surplus is one capture of an asset's coverage sitting above the floor its
// active groups require of it (#273).
type Surplus struct {
	SAC string `json:"sac"`
	// GroupID is the group whose policy set the binding floor.
	GroupID       string    `json:"group_id"`
	CoverageBps   uint32    `json:"coverage_bps"`
	FloorBps      uint32    `json:"floor_bps"`
	SurplusBps    uint32    `json:"-"`
	SurplusAmount *big.Int  `json:"-"`
	SupplyAmount  *big.Int  `json:"-"`
	ReserveAmount *big.Int  `json:"-"`
	Tier          uint32    `json:"-"`
	AsOf          time.Time `json:"as_of"`
	Ledger        uint32    `json:"ledger"`
	ClosedAt      time.Time `json:"closed_at"`
	EventID       string    `json:"event_id"`
}

// surplusCandidate is one asset's coverage inputs and binding floor, read back
// after the batch's events have been applied.
type surplusCandidate struct {
	sac      string
	groupID  string
	floorBps uint32
	supply   *big.Int
	reserves *big.Int
	tier     uint32
	asOf     time.Time
}

// surplusTouch is the newest event in a batch that moved one asset's coverage.
type surplusTouch struct {
	eventID  string
	ledger   uint32
	closedAt time.Time
}

// surplusTouches picks, per asset, the newest event in this batch that can
// have moved its coverage: a supply snapshot or a reserve report. Group events
// change a floor rather than a coverage figure, so they are not touches —
// a regrouped asset's surplus is recaptured on its next report.
func surplusTouches(events []any) map[string]surplusTouch {
	touched := map[string]surplusTouch{}
	consider := func(sac string, m soroban.Meta) {
		if prev, ok := touched[sac]; ok {
			if m.Ledger < prev.ledger || (m.Ledger == prev.ledger && m.ID <= prev.eventID) {
				return
			}
		}
		touched[sac] = surplusTouch{eventID: m.ID, ledger: m.Ledger, closedAt: m.ClosedAt}
	}
	for _, ev := range events {
		switch e := ev.(type) {
		case soroban.SupplyPosted:
			consider(e.SAC, e.Meta)
		case soroban.ReservePosted:
			consider(e.SAC, e.Meta)
		}
	}
	return touched
}

// captureSurplus records the excess coverage of every asset this batch moved
// that is both in an active group and above that group's floor (#273).
//
// It runs inside the ingest transaction, after latest_coverage has been
// refreshed, so the figures it reads are the ones the batch just wrote. The
// basis-point arithmetic goes through coverage.BPS, the same function the read
// path and the contract parity tests use, so a surplus can never disagree with
// the coverage figure it was derived from.
func captureSurplus(ctx context.Context, tx pgx.Tx, events []any) error {
	touched := surplusTouches(events)
	if len(touched) == 0 {
		return nil
	}
	sacs := make([]string, 0, len(touched))
	for sac := range touched {
		sacs = append(sacs, sac)
	}
	candidates, err := surplusCandidates(ctx, tx, sacs)
	if err != nil {
		return err
	}
	for _, c := range candidates {
		bps := coverage.BPS(c.reserves, c.supply)
		if bps <= c.floorBps {
			continue
		}
		t := touched[c.sac]
		// Reserves beyond what the floor requires. Zero supply reports as
		// fully covered on chain and owes nothing, so there is no meaningful
		// amount of surplus to record against it; the bps figure above has
		// already saturated.
		required := new(big.Int).Mul(c.supply, big.NewInt(int64(c.floorBps)))
		required.Div(required, big.NewInt(10_000))
		amount := new(big.Int).Sub(c.reserves, required)
		if amount.Sign() < 0 {
			amount = big.NewInt(0)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO surplus_distributions
			    (sac, event_id, group_id, coverage_bps, floor_bps, surplus_bps,
			     surplus_amount, supply_amount, reserve_amount, tier, as_of, ledger, closed_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT (sac, event_id) DO NOTHING`,
			c.sac, t.eventID, c.groupID, int64(bps), int64(c.floorBps), int64(bps-c.floorBps),
			amount.String(), c.supply.String(), c.reserves.String(), int16(c.tier),
			c.asOf, int64(t.ledger), t.closedAt); err != nil {
			return fmt.Errorf("capture surplus for %s: %w", c.sac, err)
		}
	}
	return nil
}

// surplusCandidates reads the coverage inputs and binding floor of each asset
// that has both. Assets in no active group, or with no supply snapshot or no
// qualifying report, cannot be in surplus and are left out.
//
// The report chosen per asset is the freshest by as_of, with the strongest
// tier breaking a tie — exactly what coverage.Best selects.
func surplusCandidates(ctx context.Context, tx pgx.Tx, sacs []string) ([]surplusCandidate, error) {
	rows, err := tx.Query(ctx, `
		SELECT lc.sac, f.group_id, f.floor_bps, lc.supply_amount::text,
		       lc.report_amount::text, lc.tier, lc.as_of
		FROM (
		    SELECT DISTINCT ON (sac) sac, supply_amount, report_amount, tier, as_of
		    FROM latest_coverage
		    WHERE sac = ANY($1)
		      AND tier > 0
		      AND supply_amount IS NOT NULL
		      AND report_amount IS NOT NULL
		    ORDER BY sac, as_of DESC, tier DESC
		) lc
		JOIN (
		    SELECT DISTINCT ON (m.sac) m.sac, g.group_id, g.min_coverage_bps AS floor_bps
		    FROM asset_group_members m
		    JOIN asset_groups g ON g.group_id = m.group_id
		    WHERE g.active AND m.sac = ANY($1)
		    ORDER BY m.sac, g.min_coverage_bps DESC, g.group_id
		) f ON f.sac = lc.sac`, sacs)
	if err != nil {
		return nil, fmt.Errorf("read surplus candidates: %w", err)
	}
	defer rows.Close()
	var out []surplusCandidate
	for rows.Next() {
		var c surplusCandidate
		var floorBps int64
		var tier int16
		var supply, reserves string
		if err := rows.Scan(&c.sac, &c.groupID, &floorBps, &supply, &reserves, &tier, &c.asOf); err != nil {
			return nil, fmt.Errorf("scan surplus candidate: %w", err)
		}
		if c.supply, err = parseAmount(supply); err != nil {
			return nil, fmt.Errorf("surplus supply for %s: %w", c.sac, err)
		}
		if c.reserves, err = parseAmount(reserves); err != nil {
			return nil, fmt.Errorf("surplus reserves for %s: %w", c.sac, err)
		}
		c.floorBps = uint32(floorBps)
		c.tier = uint32(tier)
		out = append(out, c)
	}
	return out, rows.Err()
}

// AssetSurplus returns an asset's excess-coverage history, newest first.
func (s *Store) AssetSurplus(ctx context.Context, sac string, limit int) ([]Surplus, error) {
	defer measureQuery("asset_surplus")()
	rows, err := s.pool.Query(ctx, `
		SELECT sac, event_id, group_id, coverage_bps, floor_bps, surplus_bps,
		       surplus_amount::text, supply_amount::text, reserve_amount::text,
		       tier, as_of, ledger, closed_at
		FROM surplus_distributions
		WHERE sac = $1
		ORDER BY ledger DESC, event_id COLLATE "C" DESC
		LIMIT $2`, sac, limit)
	return scanSurplus(rows, err)
}

// GroupSurplus returns one group's captured surplus across its members,
// newest first: the distribution of excess coverage within the group.
func (s *Store) GroupSurplus(ctx context.Context, groupID string, limit int) ([]Surplus, error) {
	defer measureQuery("group_surplus")()
	rows, err := s.pool.Query(ctx, `
		SELECT sac, event_id, group_id, coverage_bps, floor_bps, surplus_bps,
		       surplus_amount::text, supply_amount::text, reserve_amount::text,
		       tier, as_of, ledger, closed_at
		FROM surplus_distributions
		WHERE group_id = $1
		ORDER BY ledger DESC, sac
		LIMIT $2`, groupID, limit)
	return scanSurplus(rows, err)
}

func scanSurplus(rows pgx.Rows, err error) ([]Surplus, error) {
	if err != nil {
		return nil, fmt.Errorf("query surplus: %w", err)
	}
	defer rows.Close()
	out := []Surplus{}
	for rows.Next() {
		var s Surplus
		var coverageBps, floorBps, surplusBps, ledger int64
		var tier int16
		var surplusAmount, supplyAmount, reserveAmount string
		if err := rows.Scan(&s.SAC, &s.EventID, &s.GroupID, &coverageBps, &floorBps, &surplusBps,
			&surplusAmount, &supplyAmount, &reserveAmount, &tier, &s.AsOf, &ledger, &s.ClosedAt); err != nil {
			return nil, fmt.Errorf("scan surplus: %w", err)
		}
		if s.SurplusAmount, err = parseAmount(surplusAmount); err != nil {
			return nil, err
		}
		if s.SupplyAmount, err = parseAmount(supplyAmount); err != nil {
			return nil, err
		}
		if s.ReserveAmount, err = parseAmount(reserveAmount); err != nil {
			return nil, err
		}
		s.CoverageBps = uint32(coverageBps)
		s.FloorBps = uint32(floorBps)
		s.SurplusBps = uint32(surplusBps)
		s.Tier = uint32(tier)
		s.Ledger = uint32(ledger)
		out = append(out, s)
	}
	return out, rows.Err()
}
