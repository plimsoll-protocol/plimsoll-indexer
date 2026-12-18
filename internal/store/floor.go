package store

import (
	"context"
	"fmt"
	"time"
)

// AssetFloorGroup is one active asset group that an asset belongs to, and the
// minimum coverage that group's policy requires of its members.
type AssetFloorGroup struct {
	GroupID        string    `json:"group_id"`
	MinCoverageBps uint32    `json:"min_coverage_bps"`
	UpdatedLedger  uint32    `json:"updated_ledger"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// AssetCoverageFloor returns the active groups an asset belongs to, strictest
// policy first (#272).
//
// Removed groups are left out: their row survives a removal so that replaying
// an older `asset_group_set` cannot bring them back, but an inactive group
// requires nothing of its former members. An asset in no active group has no
// configured floor and the slice is empty, which is not an error — most assets
// are in no group at all.
func (s *Store) AssetCoverageFloor(ctx context.Context, sac string) ([]AssetFloorGroup, error) {
	defer measureQuery("asset_coverage_floor")()
	rows, err := s.pool.Query(ctx, `
		SELECT g.group_id, g.min_coverage_bps, g.updated_ledger, g.updated_at
		FROM asset_group_members m
		JOIN asset_groups g ON g.group_id = m.group_id
		WHERE m.sac = $1 AND g.active
		ORDER BY g.min_coverage_bps DESC, g.group_id`, sac)
	if err != nil {
		return nil, fmt.Errorf("query asset coverage floor: %w", err)
	}
	defer rows.Close()
	out := []AssetFloorGroup{}
	for rows.Next() {
		var g AssetFloorGroup
		var minBps, ledger int64
		if err := rows.Scan(&g.GroupID, &minBps, &ledger, &g.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan asset coverage floor: %w", err)
		}
		g.MinCoverageBps = uint32(minBps)
		g.UpdatedLedger = uint32(ledger)
		out = append(out, g)
	}
	return out, rows.Err()
}
