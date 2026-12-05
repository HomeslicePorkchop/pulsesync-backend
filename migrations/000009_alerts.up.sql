-- Every alert the stream workers raise (#39), for
-- GET /v1/patients/{id}/alerts. The persist service stores each one from the
-- alerts topic.
--
-- Delivery is at least once. A redelivered alert keeps its alert_id and its
-- triggering frame's sent_at (the workers derive the ID from that frame), but
-- not detected_at, which a retried detection stamps afresh. So the table is
-- partitioned on sent_at and deduplicated on (alert_id, sent_at): TimescaleDB
-- requires every unique index to include the partitioning column, and the
-- first delivery stored wins. A device-connection alert's sent_at is the
-- device's last frame before it went silent.
--
-- metric and severity match pulsesync.v1 without their prefixes, as in
-- thresholds. Like telemetry, there's no reference to patients. The alert's
-- hop timestamps (#11) stay in alert_hops, which joins on alert_id.
CREATE TABLE alerts (
    alert_id       text NOT NULL CHECK (alert_id ~ '^[0-9a-f]{32}$'),
    patient_id     text NOT NULL,
    metric         text NOT NULL CHECK (metric IN ('HEART_RATE', 'SPO2', 'TEMPERATURE', 'DEVICE_CONNECTION')),
    severity       text NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    -- The observed value and the threshold it crossed, in the metric's unit.
    value          double precision NOT NULL,
    threshold      double precision NOT NULL,
    -- 0 for an instant rule; otherwise the length of the evaluation window.
    window_seconds integer NOT NULL CHECK (window_seconds >= 0),
    sent_at        timestamptz NOT NULL,
    detected_at    timestamptz NOT NULL,
    stored_at      timestamptz NOT NULL DEFAULT now()
);

SELECT create_hypertable('alerts', by_range('sent_at', INTERVAL '7 days'));

CREATE UNIQUE INDEX alerts_dedup_idx ON alerts (alert_id, sent_at);
-- A patient's alerts by when they were raised, newest first, for paging.
CREATE INDEX alerts_patient_detected_idx ON alerts (patient_id, detected_at DESC, alert_id DESC);

-- Kept as long as telemetry, so every alert's readings can still be shown.
SELECT add_retention_policy('alerts', drop_after => INTERVAL '30 days');
