package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// applyBondLocked records a disputer's bond on a dispute. A replayed lock is
// ignored, and the partial unique index keeps one open bond per report and
// disputer.
func applyBondLocked(ctx context.Context, tx pgx.Tx, e soroban.BondLocked) (pgconn.CommandTag, error) {
	return tx.Exec(ctx, `
		INSERT INTO dispute_bonds
		  (locked_event_id, sac, report_as_of, disputer, amount, status,
		   locked_ledger, locked_at, locked_tx_hash)
		VALUES ($1, $2, $3, $4, $5::numeric, 'locked', $6, $7, $8)
		ON CONFLICT DO NOTHING`,
		e.ID, e.SAC, e.AsOf, e.Disputer, e.Amount.String(), int64(e.Ledger), e.ClosedAt, e.TxHash)
}

// applyBondReleased closes the newest open bond on the same report and
// disputer. The order guard keeps an older release event from closing a bond
// opened after it.
func applyBondReleased(ctx context.Context, tx pgx.Tx, e soroban.BondReleased) (pgconn.CommandTag, error) {
	status := "released"
	freed := e.Amount.String()
	if e.Forfeited {
		status = "forfeited"
		freed = "0"
	}
	return tx.Exec(ctx, `
		UPDATE dispute_bonds
		SET status = $5, released_event_id = $1, released_ledger = $2,
		    released_at = $3, released_tx_hash = $4, released_amount = $6::numeric
		WHERE locked_event_id = (
		    SELECT locked_event_id FROM dispute_bonds
		    WHERE sac = $7 AND report_as_of = $8 AND disputer = $9 AND status = 'locked'
		      AND (locked_ledger, locked_event_id COLLATE "C") < ($2, $1 COLLATE "C")
		    ORDER BY locked_ledger DESC, locked_event_id DESC
		    LIMIT 1)`,
		e.ID, int64(e.Ledger), e.ClosedAt, e.TxHash, status, freed,
		e.SAC, e.AsOf, e.Disputer)
}

// DisputeBond is one dispute bond and its outcome.
type DisputeBond struct {
	ID              int64
	SAC             string
	ReportAsOf      time.Time
	Disputer        string
	Amount          string
	Status          string
	LockedLedger    uint32
	LockedAt        time.Time
	LockedTxHash    string
	ReleasedEventID string
	ReleasedLedger  *uint32
	ReleasedAt      *time.Time
	ReleasedTxHash  string
	ReleasedAmount  *string
}

// DisputeBonds returns an asset's bonds newest-locked first. An empty sac
// returns every bond.
func (s *Store) DisputeBonds(ctx context.Context, sac string, limit int) ([]DisputeBond, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	defer measureQuery("dispute_bonds")()
	rows, err := s.pool.Query(ctx, `
		SELECT id, sac, report_as_of, disputer, amount::text, status,
		       locked_ledger, locked_at, locked_tx_hash,
		       COALESCE(released_event_id, ''), released_ledger, released_at,
		       COALESCE(released_tx_hash, ''), released_amount::text
		FROM dispute_bonds
		WHERE ($1 = '' OR sac = $1)
		ORDER BY locked_at DESC, id DESC
		LIMIT $2`, sac, limit)
	if err != nil {
		return nil, fmt.Errorf("query dispute bonds: %w", err)
	}
	defer rows.Close()
	var out []DisputeBond
	for rows.Next() {
		var b DisputeBond
		var lockedLedger int64
		var releasedLedger *int64
		var releasedAmount *string
		if err := rows.Scan(&b.ID, &b.SAC, &b.ReportAsOf, &b.Disputer, &b.Amount, &b.Status,
			&lockedLedger, &b.LockedAt, &b.LockedTxHash,
			&b.ReleasedEventID, &releasedLedger, &b.ReleasedAt, &b.ReleasedTxHash, &releasedAmount); err != nil {
			return nil, fmt.Errorf("scan dispute bond: %w", err)
		}
		b.LockedLedger = uint32(lockedLedger)
		b.ReportAsOf, b.LockedAt = b.ReportAsOf.UTC(), b.LockedAt.UTC()
		if releasedLedger != nil {
			v := uint32(*releasedLedger)
			b.ReleasedLedger = &v
		}
		if b.ReleasedAt != nil {
			at := b.ReleasedAt.UTC()
			b.ReleasedAt = &at
		}
		if releasedAmount != nil {
			v := *releasedAmount
			b.ReleasedAmount = &v
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read dispute bonds: %w", err)
	}
	return out, nil
}
