-- Registers the simulator's devices and patients (pulsesync-sim-bench), so
-- ingest accepts their frames: device <prefix>-dev-N is assigned to patient
-- <prefix>-pat-N, for N = 1..:n, zero-padded to at least 5 digits like the
-- simulator's IDs. Synthetic data only. Safe to re-run; existing rows are kept.
--
-- Run with `make seed-sim` (SIM_DEVICES, SIM_PREFIX).

\set ON_ERROR_STOP on

BEGIN;

CREATE TEMP TABLE sim ON COMMIT DROP AS
SELECT
    format('%s-pat-%s', :'prefix', lpad(i::text, greatest(5, length(i::text)), '0')) AS patient_id,
    format('%s-dev-%s', :'prefix', lpad(i::text, greatest(5, length(i::text)), '0')) AS device_id,
    i
FROM generate_series(1, :'n'::int) AS i;

INSERT INTO patients (id, display_name)
SELECT patient_id, format('Simulated patient %s', i) FROM sim
ON CONFLICT (id) DO NOTHING;

INSERT INTO devices (id, patient_id)
SELECT device_id, patient_id FROM sim
ON CONFLICT (id) DO NOTHING;

COMMIT;
