package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// LedgerCheckpoint is the hash a ledger had when it was ingested (#363).
type LedgerCheckpoint struct {
	Ledger   uint32
	Hash     string
	ClosedAt time.Time
}

// Reorg is a confirmed disagreement between the chain and the index: the
// ledger at Checkpoint now has NewHash, and Ancestor is the newest checkpoint
// both still share.
type Reorg struct {
	Ancestor   LedgerCheckpoint
	Checkpoint LedgerCheckpoint
	NewHash    string
}

// RollbackResult counts the rows a rollback deleted.
type RollbackResult struct {
	RawEvents       int64
	Assets          int64
	SupplySnapshots int64
	ReserveReports  int64
}

// ErrCheckpointChanged is returned by RollbackReorg when the checkpoint the
// reorg was detected at is no longer stored with its old hash: another
// instance has already rolled back.
var ErrCheckpointChanged = errors.New("ledger checkpoint changed since the reorg was detected")

// LedgerCheckpoints returns the stored checkpoints, newest first.
func (s *Store) LedgerCheckpoints(ctx context.Context) ([]LedgerCheckpoint, error) {
	defer measureQuery("ledger_checkpoints")()
	rows, err := s.pool.Query(ctx, `SELECT ledger, hash, closed_at FROM ledger_checkpoints ORDER BY ledger DESC`)
	if err != nil {
		return nil, fmt.Errorf("query ledger checkpoints: %w", err)
	}
	defer rows.Close()
	var out []LedgerCheckpoint
	for rows.Next() {
		var c LedgerCheckpoint
		var ledger int64
		if err := rows.Scan(&ledger, &c.Hash, &c.ClosedAt); err != nil {
			return nil, fmt.Errorf("scan ledger checkpoint: %w", err)
		}
		c.Ledger = uint32(ledger)
		c.ClosedAt = c.ClosedAt.UTC()
		out = append(out, c)
	}
	return out, rows.Err()
}

// SaveLedgerCheckpoint stores c and deletes the checkpoints more than keep
// ledgers below it. A ledger already stored keeps its first hash: only a
// rollback may replace it.
func (s *Store) SaveLedgerCheckpoint(ctx context.Context, c LedgerCheckpoint, keep uint32) error {
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO ledger_checkpoints (ledger, hash, closed_at) VALUES ($1, $2, $3)
		ON CONFLICT (ledger) DO NOTHING`, int64(c.Ledger), c.Hash, c.ClosedAt); err != nil {
		return fmt.Errorf("save ledger checkpoint: %w", err)
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM ledger_checkpoints WHERE ledger < $1`,
		int64(c.Ledger)-int64(keep)); err != nil {
		return fmt.Errorf("prune ledger checkpoints: %w", err)
	}
	return nil
}

// endOfLedger is the cursor RPC itself returns after serving all of ledger.
func endOfLedger(ledger uint32) string {
	c := protocol.MaxCursor
	c.Ledger = ledger
	return c.String()
}

// RollbackReorg undoes everything indexed after r.Ancestor, in one
// transaction, and rewinds every ingest cursor that had passed it, so the next
// ingest reads the replacement ledgers.
//
// Rows that log an event are deleted. Rows that hold current state (reporters,
// stakes, asset groups, aliases, tags, freezes) may have been overwritten by an
// undone event, so they are rebuilt from the surviving raw events. A reporter with none (its history
// predates raw_events) is left inactive, not deleted, for the reconciler to
// restore from the registry.
//
// Rows recovered from contract state carry no event ledger, so they are
// deleted when they were posted after the ancestor closed; the reconciler
// reads them again.
func (s *Store) RollbackReorg(ctx context.Context, r Reorg) (RollbackResult, error) {
	defer measureQuery("rollback_reorg")()
	var out RollbackResult
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return out, fmt.Errorf("begin rollback: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Every ApplyEvents ends by writing its cursor, so this keeps another
	// instance from committing a page halfway through.
	if _, err := tx.Exec(ctx, `LOCK TABLE ingest_cursor, ledger_checkpoints IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return out, fmt.Errorf("lock ingest cursors: %w", err)
	}
	for _, c := range []LedgerCheckpoint{r.Ancestor, r.Checkpoint} {
		var same bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM ledger_checkpoints WHERE ledger = $1 AND hash = $2)`,
			int64(c.Ledger), c.Hash).Scan(&same); err != nil {
			return out, fmt.Errorf("recheck ledger checkpoint: %w", err)
		}
		if !same {
			return out, ErrCheckpointChanged
		}
	}

	ancestor, closed := int64(r.Ancestor.Ledger), r.Ancestor.ClosedAt
	if out, err = deleteAfter(ctx, tx, ancestor, closed); err != nil {
		return out, err
	}
	if err := reopenAfter(ctx, tx, ancestor, closed); err != nil {
		return out, err
	}
	end := endOfLedger(r.Ancestor.Ledger)
	if err := rebuildStateAfter(ctx, tx, ancestor, end); err != nil {
		return out, err
	}

	// A cursor still behind the ancestor (a stream catching up) must not be
	// moved forward, so the cursor itself is compared, not the scanned ledger.
	if _, err := tx.Exec(ctx, `
		UPDATE ingest_cursor SET cursor = $1, updated_at = now()
		WHERE cursor COLLATE "C" > $1`, end); err != nil {
		return out, fmt.Errorf("rewind ingest cursors: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE ingest_cursor c
		SET ledger = LEAST(c.ledger, $1),
		    event_at = CASE WHEN c.event_ledger > $1 THEN last.closed_at ELSE c.event_at END,
		    event_ledger = CASE WHEN c.event_ledger > $1 THEN COALESCE(last.ledger, 0) ELSE c.event_ledger END
		FROM (SELECT 1) one
		LEFT JOIN LATERAL (SELECT ledger, closed_at FROM raw_events ORDER BY id DESC LIMIT 1) last ON true
		WHERE c.ledger > $1 OR c.event_ledger > $1`, ancestor); err != nil {
		return out, fmt.Errorf("rewind ingest progress: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM ledger_checkpoints WHERE ledger > $1`, ancestor); err != nil {
		return out, fmt.Errorf("delete replaced checkpoints: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO chain_reorgs
		  (ancestor_ledger, checkpoint_ledger, old_hash, new_hash, raw_events, assets, supply_snapshots, reserve_reports)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		ancestor, int64(r.Checkpoint.Ledger), r.Checkpoint.Hash, r.NewHash,
		out.RawEvents, out.Assets, out.SupplySnapshots, out.ReserveReports); err != nil {
		return out, fmt.Errorf("record reorg: %w", err)
	}
	if err := refreshLatestCoverage(ctx, tx); err != nil {
		return out, err
	}
	if err := tx.Commit(ctx); err != nil {
		return out, fmt.Errorf("commit rollback: %w", err)
	}
	s.invalidateCoverageCache(ctx)
	return out, nil
}

// deleteAfter deletes the rows that log something later than ledger, and
// brings what is derived from them back in step.
func deleteAfter(ctx context.Context, tx pgx.Tx, ledger int64, closed time.Time) (RollbackResult, error) {
	var out RollbackResult
	hashes, err := deleteSupplyAfter(ctx, tx, ledger, closed)
	if err != nil {
		return out, err
	}
	out.SupplySnapshots = int64(len(hashes))

	rows, err := tx.Query(ctx, `
		DELETE FROM reserve_reports
		WHERE posted_ledger > $1 OR (source = 'chain' AND posted_at > $2)
		RETURNING sac`, ledger, closed)
	if err != nil {
		return out, fmt.Errorf("roll back reserve reports: %w", err)
	}
	sacs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return out, fmt.Errorf("roll back reserve reports: %w", err)
	}
	out.ReserveReports = int64(len(sacs))

	for _, d := range []struct {
		what, sql string
		count     *int64
	}{
		{"assets", `DELETE FROM assets WHERE listed_ledger > $1`, &out.Assets},
		{"raw events", `DELETE FROM raw_events WHERE ledger > $1`, &out.RawEvents},
		// The new chain can reuse an event id. One still marked as processed
		// would be skipped, and one still dead-lettered would be retried with
		// the old chain's data.
		{"processed events", `DELETE FROM processed_events WHERE ledger > $1`, nil},
		{"failed events", `DELETE FROM event_dlq WHERE ledger > $1`, nil},
		{"surplus", `DELETE FROM surplus_distributions WHERE ledger > $1`, nil},
		{"disputes", `DELETE FROM disputes WHERE opened_ledger > $1`, nil},
		{"dispute bonds", `DELETE FROM dispute_bonds WHERE locked_ledger > $1`, nil},
		{"group coverage", `DELETE FROM asset_group_coverage WHERE ledger > $1`, nil},
		{"time-locked actions", `DELETE FROM time_locked_actions WHERE proposed_ledger > $1`, nil},
		{"code epochs", `DELETE FROM contract_code_epochs WHERE ledger > $1`, nil},
	} {
		tag, err := tx.Exec(ctx, d.sql, ledger)
		if err != nil {
			return out, fmt.Errorf("roll back %s: %w", d.what, err)
		}
		if d.count != nil {
			*d.count = tag.RowsAffected()
		}
	}

	// A payload has the id of the first event that used it and is only shared
	// with later ones, so those of the deleted events are now unused. Left
	// behind, they would collide with a new event of the same id.
	if _, err := tx.Exec(ctx, `
		DELETE FROM raw_event_payloads p
		WHERE p.id COLLATE "C" > $1
		  AND NOT EXISTS (SELECT 1 FROM raw_events e WHERE e.payload_id = p.id)`,
		endOfLedger(uint32(ledger))); err != nil {
		return out, fmt.Errorf("roll back raw event payloads: %w", err)
	}

	// A breakdown is only served once a snapshot on chain backs it.
	if _, err := tx.Exec(ctx, `
		UPDATE breakdowns b SET confirmed_at = NULL
		WHERE b.hash = ANY($1)
		  AND NOT EXISTS (SELECT 1 FROM supply_snapshots s WHERE s.sac = b.sac AND s.breakdown_hash = b.hash)`,
		hashes); err != nil {
		return out, fmt.Errorf("unconfirm breakdowns: %w", err)
	}
	slices.Sort(sacs)
	for _, sac := range slices.Compact(sacs) {
		if err := refreshDiversity(ctx, tx, sac); err != nil {
			return out, err
		}
	}
	return out, nil
}

// deleteSupplyAfter deletes the supply snapshots posted after ledger and
// returns their breakdown hashes. Most snapshots are stored as the difference
// from the one before, so those that stay are encoded again.
func deleteSupplyAfter(ctx context.Context, tx pgx.Tx, ledger int64, closed time.Time) ([]string, error) {
	const after = `(posted_ledger > $1 OR (source = 'chain' AND posted_at > $2))`
	rows, err := tx.Query(ctx, `SELECT DISTINCT sac FROM supply_snapshots WHERE `+after+` ORDER BY sac`, ledger, closed)
	if err != nil {
		return nil, fmt.Errorf("find supply snapshots to roll back: %w", err)
	}
	sacs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("find supply snapshots to roll back: %w", err)
	}
	var hashes []string
	for _, sac := range sacs {
		// The lock insertSupplySnapshot takes: the reconciler must not add a
		// difference from a snapshot that is being deleted.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, sac); err != nil {
			return nil, fmt.Errorf("lock supply snapshots for %s: %w", sac, err)
		}
		values, err := supplySnapshotValues(ctx, tx, sac)
		if err != nil {
			return nil, err
		}
		rows, err := tx.Query(ctx, `
			DELETE FROM supply_snapshots WHERE `+after+` AND sac = $3
			RETURNING event_id, breakdown_hash`, ledger, closed, sac)
		if err != nil {
			return nil, fmt.Errorf("roll back supply snapshots: %w", err)
		}
		gone := map[string]bool{}
		var id, hash string
		if _, err := pgx.ForEachRow(rows, []any{&id, &hash}, func() error {
			gone[id] = true
			hashes = append(hashes, hash)
			return nil
		}); err != nil {
			return nil, fmt.Errorf("roll back supply snapshots: %w", err)
		}
		values = slices.DeleteFunc(values, func(v supplySnapshotValue) bool { return gone[v.eventID] })
		if err := reencodeSupplySnapshotValues(ctx, tx, sac, values); err != nil {
			return nil, err
		}
	}
	return hashes, nil
}

// reopenAfter undoes, on rows that stay, what a later event did to them.
func reopenAfter(ctx context.Context, tx pgx.Tx, ledger int64, closed time.Time) error {
	if _, err := tx.Exec(ctx, `
		UPDATE disputes SET status = 'open', resolution = '', resolved_ledger = NULL, resolved_at = NULL
		WHERE resolved_ledger > $1`, ledger); err != nil {
		return fmt.Errorf("reopen disputes: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE dispute_bonds
		SET status = 'locked', released_event_id = NULL, released_ledger = NULL,
		    released_at = NULL, released_tx_hash = NULL, released_amount = NULL
		WHERE released_ledger > $1`, ledger); err != nil {
		return fmt.Errorf("reopen dispute bonds: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE time_locked_actions
		SET status = 'pending', resolved_event_id = NULL, resolved_ledger = NULL,
		    resolved_at = NULL, resolved_tx_hash = NULL
		WHERE resolved_ledger > $1`, ledger); err != nil {
		return fmt.Errorf("reopen time-locked actions: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE contract_code_epochs SET probed_at = NULL WHERE probed_at > $1`, closed); err != nil {
		return fmt.Errorf("mark code epochs unread: %w", err)
	}
	return nil
}

// rebuildStateAfter resets the current-state rows last written after ledger and
// replays the surviving events about them. end is the last event id of ledger.
func rebuildStateAfter(ctx context.Context, tx pgx.Tx, ledger int64, end string) error {
	affected := func(what, sql string, after any) (map[string]bool, error) {
		rows, err := tx.Query(ctx, sql, after)
		if err != nil {
			return nil, fmt.Errorf("reset %s: %w", what, err)
		}
		keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, fmt.Errorf("reset %s: %w", what, err)
		}
		set := make(map[string]bool, len(keys))
		for _, k := range keys {
			set[k] = true
		}
		return set, nil
	}
	reporters, err := affected("reporters", `
		UPDATE reporters
		SET active = false, deleted_at = now(), display_name = NULL, website_uri = NULL, contact_hash = NULL,
		    updated_ledger = 0, updated_event_id = '', updated_at = now()
		WHERE updated_ledger > $1 RETURNING address`, ledger)
	if err != nil {
		return err
	}
	stakes, err := affected("stakes", `DELETE FROM reporter_stakes WHERE updated_ledger > $1 RETURNING address`, ledger)
	if err != nil {
		return err
	}
	groups, err := affected("asset groups", `DELETE FROM asset_groups WHERE updated_ledger > $1 RETURNING group_id`, ledger)
	if err != nil {
		return err
	}
	aliases, err := affected("asset aliases", `DELETE FROM asset_aliases WHERE event_id COLLATE "C" > $1 RETURNING old_sac`, end)
	if err != nil {
		return err
	}
	tags, err := affected("asset tags", `DELETE FROM asset_tags WHERE event_id COLLATE "C" > $1 RETURNING sac`, end)
	if err != nil {
		return err
	}
	// By event, not by ledger: freezing a frozen asset again keeps the ledger
	// the freeze began at.
	freezes, err := affected("asset freezes", `DELETE FROM asset_freezes WHERE event_id COLLATE "C" > $1 RETURNING sac`, end)
	if err != nil {
		return err
	}
	if len(reporters)+len(stakes)+len(groups)+len(aliases)+len(tags)+len(freezes) == 0 {
		return nil
	}

	events, err := storedStateEvents(ctx, tx)
	if err != nil {
		return err
	}
	for _, ev := range events {
		var replay bool
		switch e := ev.(type) {
		case soroban.ReporterSet:
			replay = reporters[e.Reporter]
		case soroban.ReporterMetadataUpdated:
			replay = reporters[e.Reporter]
		case soroban.ReporterRevoked:
			replay = reporters[e.Reporter]
		case soroban.StakeChanged:
			replay = stakes[e.Reporter]
		case soroban.AssetGroupSet:
			replay = groups[e.GroupID]
		case soroban.AssetGroupRemoved:
			replay = groups[e.GroupID]
		case soroban.AssetAliased:
			replay = aliases[e.Old]
		case soroban.AssetTagsUpdated:
			replay = tags[e.SAC]
		case soroban.AssetFrozen:
			replay = freezes[e.SAC]
		case soroban.AssetUnfrozen:
			replay = freezes[e.SAC]
		}
		if !replay {
			continue
		}
		if _, err := applyEvent(ctx, tx, ev); err != nil {
			return fmt.Errorf("rebuild state: %w", err)
		}
	}
	return nil
}

// storedStateEvents decodes the stored events that write current-state rows,
// in chain order.
func storedStateEvents(ctx context.Context, tx pgx.Tx) ([]any, error) {
	var topics []string
	for _, name := range []string{
		soroban.EventReporterSet, soroban.EventReporterMetadataUpdated, soroban.EventReporterRevoked,
		soroban.EventStakeChanged, soroban.EventAssetGroupSet, soroban.EventAssetGroupRemoved,
		soroban.EventAssetAliased, soroban.EventAssetTagsUpdated, soroban.EventAssetFrozen, soroban.EventAssetUnfrozen,
	} {
		sym := xdr.ScSymbol(name)
		topic, err := xdr.MarshalBase64(xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym})
		if err != nil {
			return nil, fmt.Errorf("encode topic %s: %w", name, err)
		}
		topics = append(topics, topic)
	}
	rows, err := tx.Query(ctx, selectRawEvents+`
		WHERE p.topics_xdr[1] = ANY($1) ORDER BY e.id COLLATE "C"`, topics)
	if err != nil {
		return nil, fmt.Errorf("read raw events: %w", err)
	}
	raw, err := scanRawEvents(rows)
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(raw))
	for _, r := range raw {
		// Ingestion keeps an event it cannot decode in raw_events and never
		// applies it, so it changed no state and must not stop a rollback.
		if ev, err := soroban.Decode(r.Info()); err == nil && ev != nil {
			out = append(out, ev)
		}
	}
	return out, nil
}
