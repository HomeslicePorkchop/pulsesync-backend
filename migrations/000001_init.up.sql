-- Initial schema: reference tables for patients, devices, alert thresholds and
-- FCM tokens, plus the telemetry hypertable.
--
-- IDs (patients.id, devices.id, ...) are opaque text matching the string IDs
-- in schemas/pulsesync/v1. They must never be MRNs or names; the patient's
-- name lives only in patients.display_name.

CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE patients (
    id           text PRIMARY KEY,
    display_name text NOT NULL,
    ward         text,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE devices (
    id         text PRIMARY KEY,
    patient_id text REFERENCES patients (id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX devices_patient_id_idx ON devices (patient_id);

-- Alert thresholds. A row with patient_id NULL is the default for every
-- patient; a row with a patient_id overrides it for that patient (#7).
CREATE TABLE thresholds (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_id     text REFERENCES patients (id) ON DELETE CASCADE,
    -- Matches pulsesync.v1.Metric without the METRIC_ prefix.
    metric         text NOT NULL CHECK (metric IN ('HEART_RATE', 'SPO2', 'TEMPERATURE')),
    severity       text NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    -- Alert when the value goes below min_value or above max_value. Either
    -- bound may be NULL, but not both.
    min_value      double precision,
    max_value      double precision,
    -- 0 for an instant rule; otherwise the length of the evaluation window.
    window_seconds integer NOT NULL DEFAULT 0 CHECK (window_seconds >= 0),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    CHECK (min_value IS NOT NULL OR max_value IS NOT NULL),
    CHECK (min_value IS NULL OR max_value IS NULL OR min_value < max_value),
    UNIQUE NULLS NOT DISTINCT (patient_id, metric, severity, window_seconds)
);

-- FCM registration tokens for caregiver phones and browsers (#9).
CREATE TABLE fcm_tokens (
    token        text PRIMARY KEY,
    user_id      text NOT NULL,
    platform     text NOT NULL CHECK (platform IN ('ANDROID', 'IOS', 'WEB')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX fcm_tokens_user_id_idx ON fcm_tokens (user_id);

-- One row per validated pulsesync.v1.TelemetryFrame (#8).
--
-- Partitioned on sent_at (the device clock) because TimescaleDB requires every
-- unique index to include the partitioning column, and the dedup key must be
-- stable across retries: a frame the device resends, or that Kafka redelivers,
-- keeps its device_id, seq and sent_at, so the unique index below lets #8
-- insert with ON CONFLICT DO NOTHING. ingested_at is set fresh by ingest on
-- every request, so it can't be part of that key. Ingest (#4) must reject
-- frames whose sent_at is far from the server clock, so a skewed device can't
-- land rows in distant chunks.
CREATE TABLE telemetry (
    sent_at             timestamptz NOT NULL,
    ingested_at         timestamptz NOT NULL,
    device_id           text NOT NULL,
    patient_id          text NOT NULL,
    seq                 bigint NOT NULL CHECK (seq >= 0 AND seq <= 4294967295),
    heart_rate_bpm      double precision,
    spo2_percent        double precision,
    temperature_celsius double precision
);

SELECT create_hypertable('telemetry', by_range('sent_at', INTERVAL '1 day'));

CREATE UNIQUE INDEX telemetry_dedup_idx ON telemetry (device_id, seq, sent_at);
CREATE INDEX telemetry_patient_time_idx ON telemetry (patient_id, sent_at DESC);
