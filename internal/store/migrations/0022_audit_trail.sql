-- Durable record of data mutations made through the indexer's write paths, so
-- an operator can see who changed what and when. Chain-derived rows remain
-- auditable through raw_events and the per-asset AuditHistory query.
CREATE TABLE audit_trail (
    id          BIGSERIAL PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor       TEXT NOT NULL,
    action      TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id   TEXT NOT NULL DEFAULT '',
    details     JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX audit_trail_occurred_at_idx ON audit_trail (occurred_at DESC, id DESC);
CREATE INDEX audit_trail_entity_idx ON audit_trail (entity_type, entity_id);
CREATE INDEX audit_trail_action_idx ON audit_trail (action);
CREATE INDEX audit_trail_actor_idx ON audit_trail (actor);
