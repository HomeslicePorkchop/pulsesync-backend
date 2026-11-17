-- When each alert reached each staff member's phone (#52): the received_at
-- hop Experiment 1 needs, reported by the mobile app with
-- POST /v1/me/alert-receipts. The first report per user and alert is kept;
-- the app can send the same one twice. Like threshold_changes, there's no
-- reference to staff, so an experiment's receipts outlive a staff row.
-- received_at is the phone's clock.
CREATE TABLE alert_receipts (
    user_id     text NOT NULL CHECK (length(user_id) BETWEEN 1 AND 128),
    alert_id    text NOT NULL CHECK (alert_id ~ '^[0-9a-f]{32}$'),
    received_at timestamptz NOT NULL,
    delivery    text NOT NULL CHECK (delivery IN ('foreground', 'background')),
    reported_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, alert_id)
);

-- One alert's receipts, across its recipients.
CREATE INDEX alert_receipts_alert_id_idx ON alert_receipts (alert_id);
-- A user's recent receipts, for the per-user cap on reports.
CREATE INDEX alert_receipts_user_reported_idx ON alert_receipts (user_id, reported_at);
