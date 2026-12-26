package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func formatInt64(v int64) string { return strconv.FormatInt(v, 10) }

type auditActorKey struct{}

// WithAuditActor returns a context that records actor on audit entries written
// by store mutations. An empty actor is treated as "system".
func WithAuditActor(ctx context.Context, actor string) context.Context {
	if actor == "" {
		actor = "system"
	}
	return context.WithValue(ctx, auditActorKey{}, actor)
}

// AuditActor returns the actor stored with mutations made under ctx.
func AuditActor(ctx context.Context) string {
	if actor, ok := ctx.Value(auditActorKey{}).(string); ok && actor != "" {
		return actor
	}
	return "system"
}

// AuditEntry is one row of the audit trail: a data mutation made through the
// indexer's write paths.
type AuditEntry struct {
	ID         int64           `json:"id"`
	OccurredAt time.Time       `json:"occurred_at"`
	Actor      string          `json:"actor"`
	Action     string          `json:"action"`
	EntityType string          `json:"entity_type"`
	EntityID   string          `json:"entity_id"`
	Details    json.RawMessage `json:"details"`
}

// AuditFilter narrows ListAuditTrail. Empty fields match every row.
type AuditFilter struct {
	Actor      string
	Action     string
	EntityType string
	EntityID   string
	// AfterID returns entries older than this id, newest first.
	AfterID int64
	Since   *time.Time
	Until   *time.Time
	Limit   int
}

type auditExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// recordAudit appends one entry inside the caller's transaction or pool. actor
// defaults to the context actor. Details are encoded as JSON; secrets must not
// be included.
func recordAudit(ctx context.Context, q auditExecer, actor, action, entityType, entityID string, details map[string]any) error {
	if actor == "" {
		actor = AuditActor(ctx)
	}
	payload := []byte("{}")
	if len(details) > 0 {
		encoded, err := json.Marshal(details)
		if err != nil {
			return fmt.Errorf("encode audit details: %w", err)
		}
		payload = encoded
	}
	if _, err := q.Exec(ctx, `
		INSERT INTO audit_trail (actor, action, entity_type, entity_id, details)
		VALUES ($1, $2, $3, $4, $5::jsonb)`,
		actor, action, entityType, entityID, string(payload)); err != nil {
		return fmt.Errorf("record audit trail entry: %w", err)
	}
	return nil
}

// RecordAudit appends one entry to the audit trail. It is the explicit path
// for callers whose mutation is not wrapped by one of the store methods that
// record automatically.
func (s *Store) RecordAudit(ctx context.Context, entry AuditEntry) error {
	actor := entry.Actor
	if actor == "" {
		actor = AuditActor(ctx)
	}
	var details map[string]any
	if len(entry.Details) > 0 {
		if err := json.Unmarshal(entry.Details, &details); err != nil {
			return fmt.Errorf("decode audit details: %w", err)
		}
	}
	return recordAudit(ctx, s.pool, actor, entry.Action, entry.EntityType, entry.EntityID, details)
}

// ListAuditTrail returns audit entries newest first.
func (s *Store) ListAuditTrail(ctx context.Context, filter AuditFilter) ([]AuditEntry, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, occurred_at, actor, action, entity_type, entity_id, details
		FROM audit_trail
		WHERE ($1 = '' OR actor = $1)
		  AND ($2 = '' OR action = $2)
		  AND ($3 = '' OR entity_type = $3)
		  AND ($4 = '' OR entity_id = $4)
		  AND ($5::bigint = 0 OR id < $5)
		  AND ($6::timestamptz IS NULL OR occurred_at >= $6)
		  AND ($7::timestamptz IS NULL OR occurred_at < $7)
		ORDER BY id DESC
		LIMIT $8`,
		filter.Actor, filter.Action, filter.EntityType, filter.EntityID,
		filter.AfterID, filter.Since, filter.Until, limit)
	if err != nil {
		return nil, fmt.Errorf("query audit trail: %w", err)
	}
	defer rows.Close()
	var out []AuditEntry
	for rows.Next() {
		var e AuditEntry
		var details []byte
		if err := rows.Scan(&e.ID, &e.OccurredAt, &e.Actor, &e.Action, &e.EntityType, &e.EntityID, &details); err != nil {
			return nil, fmt.Errorf("scan audit trail entry: %w", err)
		}
		e.OccurredAt = e.OccurredAt.UTC()
		e.Details = json.RawMessage(details)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read audit trail: %w", err)
	}
	return out, nil
}
