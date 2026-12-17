package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// Asset succession (asset_aliases), tags (asset_tags) and freezes
// (asset_freezes): the current state each of those coverage-ledger events
// leaves an asset in.
//
// Every write applies an event only when it is newer than the one the row
// already reflects, by RPC event id, which is chain order when compared
// byte-wise. The same event applied again changes nothing unless it decodes to
// different data, which is what a `replay` after a decoder fix needs; an older
// event replayed after a newer one never wins.

// applyAssetEvent writes one succession, tag or freeze event. It is called
// from applyEvent inside the ingest transaction.
func applyAssetEvent(ctx context.Context, tx pgx.Tx, ev any) (pgconn.CommandTag, error) {
	switch e := ev.(type) {
	case soroban.AssetAliased:
		return tx.Exec(ctx, `
			INSERT INTO asset_aliases (old_sac, new_sac, aliased_ledger, aliased_at, tx_hash, event_id)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (old_sac) DO UPDATE
			SET new_sac = EXCLUDED.new_sac, aliased_ledger = EXCLUDED.aliased_ledger,
			    aliased_at = EXCLUDED.aliased_at, tx_hash = EXCLUDED.tx_hash,
			    event_id = EXCLUDED.event_id
			WHERE asset_aliases.event_id COLLATE "C" < EXCLUDED.event_id COLLATE "C"
			   OR (asset_aliases.event_id = EXCLUDED.event_id
			       AND asset_aliases.new_sac IS DISTINCT FROM EXCLUDED.new_sac)`,
			e.Old, e.New, int64(e.Ledger), e.ClosedAt, e.TxHash, e.ID)
	case soroban.AssetTagsUpdated:
		tags := e.Tags
		if tags == nil {
			tags = []string{}
		}
		return tx.Exec(ctx, `
			INSERT INTO asset_tags (sac, tags, updated_ledger, updated_at, event_id)
			VALUES ($1, $2::text[], $3, $4, $5)
			ON CONFLICT (sac) DO UPDATE
			SET tags = EXCLUDED.tags, updated_ledger = EXCLUDED.updated_ledger,
			    updated_at = EXCLUDED.updated_at, event_id = EXCLUDED.event_id
			WHERE asset_tags.event_id COLLATE "C" < EXCLUDED.event_id COLLATE "C"
			   OR (asset_tags.event_id = EXCLUDED.event_id
			       AND asset_tags.tags IS DISTINCT FROM EXCLUDED.tags)`,
			e.SAC, tags, int64(e.Ledger), e.ClosedAt, e.ID)
	case soroban.AssetFrozen:
		// A freeze on an asset that is already frozen keeps when the freeze
		// began and takes the newer reason and admin.
		return tx.Exec(ctx, `
			INSERT INTO asset_freezes
			  (sac, frozen, reason, frozen_by, frozen_ledger, frozen_at, frozen_tx_hash, event_id)
			VALUES ($1, true, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (sac) DO UPDATE
			SET frozen = true,
			    reason = EXCLUDED.reason,
			    frozen_by = EXCLUDED.frozen_by,
			    frozen_ledger = CASE WHEN asset_freezes.frozen AND asset_freezes.event_id <> EXCLUDED.event_id
			                         THEN asset_freezes.frozen_ledger ELSE EXCLUDED.frozen_ledger END,
			    frozen_at = CASE WHEN asset_freezes.frozen AND asset_freezes.event_id <> EXCLUDED.event_id
			                     THEN asset_freezes.frozen_at ELSE EXCLUDED.frozen_at END,
			    frozen_tx_hash = CASE WHEN asset_freezes.frozen AND asset_freezes.event_id <> EXCLUDED.event_id
			                          THEN asset_freezes.frozen_tx_hash ELSE EXCLUDED.frozen_tx_hash END,
			    event_id = EXCLUDED.event_id
			WHERE asset_freezes.event_id COLLATE "C" < EXCLUDED.event_id COLLATE "C"
			   OR (asset_freezes.event_id = EXCLUDED.event_id
			       AND (asset_freezes.frozen, asset_freezes.reason, asset_freezes.frozen_by)
			           IS DISTINCT FROM (true, EXCLUDED.reason, EXCLUDED.frozen_by))`,
			e.SAC, e.Reason, e.By, int64(e.Ledger), e.ClosedAt, e.TxHash, e.ID)
	case soroban.AssetUnfrozen:
		return tx.Exec(ctx, `
			INSERT INTO asset_freezes (sac, frozen, unfrozen_ledger, unfrozen_at, event_id)
			VALUES ($1, false, $2, $3, $4)
			ON CONFLICT (sac) DO UPDATE
			SET frozen = false, unfrozen_ledger = EXCLUDED.unfrozen_ledger,
			    unfrozen_at = EXCLUDED.unfrozen_at, event_id = EXCLUDED.event_id
			WHERE asset_freezes.event_id COLLATE "C" < EXCLUDED.event_id COLLATE "C"
			   OR (asset_freezes.event_id = EXCLUDED.event_id AND asset_freezes.frozen)`,
			e.SAC, int64(e.Ledger), e.ClosedAt, e.ID)
	default:
		return pgconn.CommandTag{}, fmt.Errorf("not an asset state event: %T", ev)
	}
}

// ---- succession -------------------------------------------------------------

// AliasLink is one asset_aliased registration: SAC is deprecated in favour of
// Successor.
type AliasLink struct {
	SAC       string
	Successor string
	Ledger    uint32
	At        time.Time
	TxHash    string
}

// SuccessionAsset is what the indexer knows about one asset on a chain.
// Listed is false for an address the indexer has no asset_listed event for.
type SuccessionAsset struct {
	Code   string
	Issuer string
	Listed bool
	Frozen bool
}

// Succession is the alias chain that starts at an asset.
//
// Links[0] is the asset's own alias, Links[1] its successor's, and so on.
// Following stops at an asset with no alias, when the next asset was already
// visited (Cycle), or after the requested number of hops (Truncated, when the
// chain goes on). Predecessors are the aliases that name the asset as their
// successor, newest first. Assets describes every address that appears in
// Links or Predecessors.
type Succession struct {
	Links        []AliasLink
	Cycle        bool
	Truncated    bool
	Predecessors []AliasLink
	Assets       map[string]SuccessionAsset
}

// maxPredecessors bounds the reverse lookup; an asset that dozens of
// deprecated assets point at is listed by its newest predecessors.
const maxPredecessors = 100

// Succession follows the alias chain from sac for at most maxHops links.
func (s *Store) Succession(ctx context.Context, sac string, maxHops int) (Succession, error) {
	if maxHops < 1 {
		maxHops = 1
	}
	var out Succession
	// One more hop than asked for tells a chain that ends at the limit from one
	// that goes on past it. The path array stops the walk at the first asset
	// already visited, so a cycle ends the recursion too.
	rows, err := s.pool.Query(ctx, `
		WITH RECURSIVE chain (depth, old_sac, new_sac, aliased_ledger, aliased_at, tx_hash, path) AS (
		    SELECT 1, old_sac, new_sac, aliased_ledger, aliased_at, tx_hash, ARRAY[old_sac]
		    FROM asset_aliases
		    WHERE old_sac = $1
		  UNION ALL
		    SELECT c.depth + 1, a.old_sac, a.new_sac, a.aliased_ledger, a.aliased_at, a.tx_hash,
		           c.path || a.old_sac
		    FROM chain c
		    JOIN asset_aliases a ON a.old_sac = c.new_sac
		    WHERE c.depth <= $2 AND NOT (a.old_sac = ANY (c.path))
		)
		SELECT old_sac, new_sac, aliased_ledger, aliased_at, tx_hash
		FROM chain
		ORDER BY depth`, sac, maxHops)
	if err != nil {
		return out, fmt.Errorf("query succession of %s: %w", sac, err)
	}
	links, err := scanAliasLinks(rows)
	if err != nil {
		return out, fmt.Errorf("read succession of %s: %w", sac, err)
	}
	if len(links) > maxHops {
		links, out.Truncated = links[:maxHops], true
	}
	out.Links = links
	if !out.Truncated && len(links) > 0 {
		visited := map[string]bool{}
		for _, l := range links {
			visited[l.SAC] = true
		}
		out.Cycle = visited[links[len(links)-1].Successor]
	}

	rows, err = s.pool.Query(ctx, `
		SELECT old_sac, new_sac, aliased_ledger, aliased_at, tx_hash
		FROM asset_aliases
		WHERE new_sac = $1
		ORDER BY event_id COLLATE "C" DESC
		LIMIT $2`, sac, maxPredecessors)
	if err != nil {
		return out, fmt.Errorf("query predecessors of %s: %w", sac, err)
	}
	if out.Predecessors, err = scanAliasLinks(rows); err != nil {
		return out, fmt.Errorf("read predecessors of %s: %w", sac, err)
	}

	addresses := []string{sac}
	for _, l := range out.Links {
		addresses = append(addresses, l.Successor)
	}
	for _, l := range out.Predecessors {
		addresses = append(addresses, l.SAC)
	}
	if out.Assets, err = s.successionAssets(ctx, addresses); err != nil {
		return out, err
	}
	return out, nil
}

func (s *Store) successionAssets(ctx context.Context, addresses []string) (map[string]SuccessionAsset, error) {
	out := make(map[string]SuccessionAsset, len(addresses))
	for _, a := range addresses {
		out[a] = SuccessionAsset{}
	}
	rows, err := s.pool.Query(ctx, `
		SELECT q.sac, a.code, a.issuer, a.sac IS NOT NULL, COALESCE(f.frozen, false)
		FROM unnest($1::text[]) AS q (sac)
		LEFT JOIN assets a ON a.sac = q.sac
		LEFT JOIN asset_freezes f ON f.sac = q.sac`, addresses)
	if err != nil {
		return nil, fmt.Errorf("query succession assets: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var sac string
		var code, issuer *string
		var a SuccessionAsset
		if err := rows.Scan(&sac, &code, &issuer, &a.Listed, &a.Frozen); err != nil {
			return nil, fmt.Errorf("scan succession asset: %w", err)
		}
		if code != nil {
			a.Code = *code
		}
		if issuer != nil {
			a.Issuer = *issuer
		}
		out[sac] = a
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read succession assets: %w", err)
	}
	return out, nil
}

func scanAliasLinks(rows pgx.Rows) ([]AliasLink, error) {
	defer rows.Close()
	var out []AliasLink
	for rows.Next() {
		var l AliasLink
		var ledger int64
		if err := rows.Scan(&l.SAC, &l.Successor, &ledger, &l.At, &l.TxHash); err != nil {
			return nil, err
		}
		l.Ledger = uint32(ledger)
		l.At = l.At.UTC()
		out = append(out, l)
	}
	return out, rows.Err()
}

// ---- tags -------------------------------------------------------------------

// TagCount is a tag and how many assets carry it.
type TagCount struct {
	Tag    string
	Assets int64
}

// TaggedAsset is an asset found by tag, with its whole current tag set.
// Code and Issuer are empty, and Listed false, for an asset the indexer has
// no asset_listed event for.
type TaggedAsset struct {
	SAC           string
	Code          string
	Issuer        string
	Listed        bool
	Tags          []string
	UpdatedLedger uint32
	UpdatedAt     time.Time
}

// AssetTags returns an asset's current tags in name order; an asset that was
// never tagged, or whose tags were cleared, has none.
func (s *Store) AssetTags(ctx context.Context, sac string) ([]string, error) {
	var tags []string
	err := s.pool.QueryRow(ctx, `SELECT tags FROM asset_tags WHERE sac = $1`, sac).Scan(&tags)
	if errors.Is(err, pgx.ErrNoRows) {
		return []string{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query tags of %s: %w", sac, err)
	}
	if tags == nil {
		tags = []string{}
	}
	return tags, nil
}

// TagCounts returns every tag in use with its asset count, most used first.
func (s *Store) TagCounts(ctx context.Context) ([]TagCount, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT tag, count(*)
		FROM asset_tags, unnest(tags) AS tag
		GROUP BY tag
		ORDER BY count(*) DESC, tag COLLATE "C"`)
	if err != nil {
		return nil, fmt.Errorf("query tag counts: %w", err)
	}
	defer rows.Close()
	out := []TagCount{}
	for rows.Next() {
		var c TagCount
		if err := rows.Scan(&c.Tag, &c.Assets); err != nil {
			return nil, fmt.Errorf("scan tag count: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read tag counts: %w", err)
	}
	return out, nil
}

// AssetsByTag returns one page of the assets carrying tag, ordered by asset
// code, issuer and address, and how many carry it in all.
func (s *Store) AssetsByTag(ctx context.Context, tag string, limit, offset int) ([]TaggedAsset, int64, error) {
	var total int64
	if err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM asset_tags WHERE tags @> ARRAY[$1]::text[]`, tag).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count assets tagged %q: %w", tag, err)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT t.sac, COALESCE(a.code, ''), COALESCE(a.issuer, ''), a.sac IS NOT NULL,
		       t.tags, t.updated_ledger, t.updated_at
		FROM asset_tags t
		LEFT JOIN assets a ON a.sac = t.sac
		WHERE t.tags @> ARRAY[$1]::text[]
		ORDER BY COALESCE(a.code, '') COLLATE "C", COALESCE(a.issuer, '') COLLATE "C", t.sac COLLATE "C"
		LIMIT $2 OFFSET $3`, tag, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("query assets tagged %q: %w", tag, err)
	}
	defer rows.Close()
	out := []TaggedAsset{}
	for rows.Next() {
		var a TaggedAsset
		var ledger int64
		if err := rows.Scan(&a.SAC, &a.Code, &a.Issuer, &a.Listed, &a.Tags, &ledger, &a.UpdatedAt); err != nil {
			return nil, 0, fmt.Errorf("scan tagged asset: %w", err)
		}
		a.UpdatedLedger = uint32(ledger)
		a.UpdatedAt = a.UpdatedAt.UTC()
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read assets tagged %q: %w", tag, err)
	}
	return out, total, nil
}

// ---- freezes ----------------------------------------------------------------

// FrozenAsset is an asset the coverage ledger currently refuses reports for.
// Successor is the asset's registered alias, if it has one: a freeze usually
// retires an asset in favour of the one it was migrated to.
type FrozenAsset struct {
	SAC          string
	Code         string
	Issuer       string
	Listed       bool
	Reason       *string
	FrozenBy     *string
	FrozenLedger uint32
	FrozenAt     time.Time
	TxHash       string
	Successor    *string
}

// FrozenAssets returns one page of the currently frozen assets, most recently
// frozen first, and how many are frozen in all.
func (s *Store) FrozenAssets(ctx context.Context, limit, offset int) ([]FrozenAsset, int64, error) {
	var total int64
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM asset_freezes WHERE frozen`).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count frozen assets: %w", err)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT f.sac, COALESCE(a.code, ''), COALESCE(a.issuer, ''), a.sac IS NOT NULL,
		       f.reason, f.frozen_by, f.frozen_ledger, f.frozen_at, COALESCE(f.frozen_tx_hash, ''),
		       al.new_sac
		FROM asset_freezes f
		LEFT JOIN assets a ON a.sac = f.sac
		LEFT JOIN asset_aliases al ON al.old_sac = f.sac
		WHERE f.frozen
		ORDER BY f.frozen_ledger DESC, f.sac
		LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("query frozen assets: %w", err)
	}
	defer rows.Close()
	out := []FrozenAsset{}
	for rows.Next() {
		var a FrozenAsset
		var ledger int64
		if err := rows.Scan(&a.SAC, &a.Code, &a.Issuer, &a.Listed, &a.Reason, &a.FrozenBy,
			&ledger, &a.FrozenAt, &a.TxHash, &a.Successor); err != nil {
			return nil, 0, fmt.Errorf("scan frozen asset: %w", err)
		}
		a.FrozenLedger = uint32(ledger)
		a.FrozenAt = a.FrozenAt.UTC()
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read frozen assets: %w", err)
	}
	return out, total, nil
}
