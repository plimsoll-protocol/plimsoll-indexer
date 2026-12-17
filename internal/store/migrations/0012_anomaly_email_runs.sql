-- Daily anomaly summary emails. One row per summary window, keyed by the
-- instant the window ends (the configured send time), so each day's summary
-- is sent once however many instances run and however often they restart.
--
-- An instance claims a window by inserting its row, or by taking over a row
-- whose earlier attempt failed and whose lease (locked_until) has expired.
-- status is 'sending' while a claim is held, 'sent' once the provider
-- accepted the message, 'skipped' when the window had nothing to report and
-- empty summaries are turned off, and 'failed' after an attempt the provider
-- did not accept; a failed window is retried until attempts reaches the
-- configured maximum.
CREATE TABLE anomaly_email_runs (
    window_end    TIMESTAMPTZ PRIMARY KEY,
    window_start  TIMESTAMPTZ NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('sending', 'sent', 'skipped', 'failed')),
    attempts      INTEGER NOT NULL CHECK (attempts > 0),
    locked_until  TIMESTAMPTZ NOT NULL,
    provider      TEXT NOT NULL DEFAULT '',
    recipients    INTEGER NOT NULL DEFAULT 0,
    anomalies     INTEGER NOT NULL DEFAULT 0,
    message_id    TEXT NOT NULL DEFAULT '',
    last_error    TEXT NOT NULL DEFAULT '',
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    CHECK (window_start < window_end)
);
