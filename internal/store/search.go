package store

import (
	"context"
	"fmt"
)

type AssetSearchRecord struct {
	Code   string
	Issuer string
}

type ReporterSearchRecord struct {
	Reporter string
	Name     string
}

// SearchAssetsFullText ranks assets against the full-text index built by
// migration 0002. SearchAssets is the substring match the REST and gRPC
// endpoints use.
func (s *Store) SearchAssetsFullText(ctx context.Context, query string, limit int) ([]AssetSearchRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT code, issuer
		FROM assets
		WHERE search_vector @@ plainto_tsquery('english', $1)
		ORDER BY ts_rank(search_vector, plainto_tsquery('english', $1)) DESC
		LIMIT $2
	`, query, limit)
	if err != nil {
		return nil, fmt.Errorf("search assets: %w", err)
	}
	defer rows.Close()

	var results []AssetSearchRecord
	for rows.Next() {
		var r AssetSearchRecord
		if err := rows.Scan(&r.Code, &r.Issuer); err != nil {
			return nil, fmt.Errorf("scan asset search result: %w", err)
		}
		results = append(results, r)
	}
	return results, rows.Err()
}

func (s *Store) SearchReporters(ctx context.Context, query string, limit int) ([]ReporterSearchRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT reporter, name
		FROM reporters
		WHERE search_vector @@ plainto_tsquery('english', $1)
		ORDER BY ts_rank(search_vector, plainto_tsquery('english', $1)) DESC
		LIMIT $2
	`, query, limit)
	if err != nil {
		return nil, fmt.Errorf("search reporters: %w", err)
	}
	defer rows.Close()

	var results []ReporterSearchRecord
	for rows.Next() {
		var r ReporterSearchRecord
		if err := rows.Scan(&r.Reporter, &r.Name); err != nil {
			return nil, fmt.Errorf("scan reporter search result: %w", err)
		}
		results = append(results, r)
	}
	return results, rows.Err()
}
