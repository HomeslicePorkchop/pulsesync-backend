-- Compression and retention for the telemetry hypertable (#8).
--
-- Chunks hold one day of sent_at. Once a chunk is a day past its end, ingest
-- no longer produces frames for it (sent_at must be within 5 minutes of the
-- server clock), so it is converted to the columnstore: compressed, segmented by
-- patient so history queries (dashboard #3, API #12) read one patient's
-- segment. The ordering also includes the rest of the unique key
-- (device_id, seq), so frames persist stores late (a backlog older than a
-- day, or a replay) are still deduplicated against compressed chunks
-- efficiently. Raw telemetry is dropped after 30 days.

ALTER TABLE telemetry SET (
    timescaledb.enable_columnstore,
    timescaledb.segmentby = 'patient_id',
    timescaledb.orderby = 'sent_at DESC, device_id, seq'
);

CALL add_columnstore_policy('telemetry', after => INTERVAL '1 day');
SELECT add_retention_policy('telemetry', drop_after => INTERVAL '30 days');
