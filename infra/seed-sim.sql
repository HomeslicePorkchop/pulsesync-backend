-- Registers the simulator's devices and patients (pulsesync-sim-bench), so
-- ingest accepts their frames: device <prefix>-dev-N is assigned to patient
-- <prefix>-pat-N, for N = 1..:n, zero-padded to at least 5 digits like the
-- simulator's IDs. Patient N is placed in ward <prefix>-ward-W, for
-- W = ((N - 1) mod :wards) + 1, zero-padded to 2 digits so wards sort in
-- order (hence at most 99 wards). Synthetic data only. Safe to re-run; existing rows are kept,
-- and a patient's ward is only set while it has none, so a ward changed by
-- hand (or a re-run with another :wards) never moves anyone; a ward cleared
-- to NULL counts as none, though, and is filled in again.
--
-- Run with `make seed-sim` (SIM_DEVICES, SIM_PREFIX, SIM_WARDS).

\set ON_ERROR_STOP on

BEGIN;

-- Check the settings before any change. psql variables aren't expanded
-- inside the DO block, so pass them through settings.
SELECT set_config('pulsesync.sim_devices', :'n', true),
    set_config('pulsesync.sim_prefix', :'prefix', true),
    set_config('pulsesync.sim_wards', :'wards', true) \g /dev/null
DO $$
BEGIN
    -- Matched before it's cast, so a non-number gets this message.
    IF current_setting('pulsesync.sim_devices') !~ '^[1-9][0-9]{0,5}$' THEN
        RAISE EXCEPTION 'SIM_DEVICES must be a whole number from 1 to 100000, got "%"', current_setting('pulsesync.sim_devices');
    ELSIF current_setting('pulsesync.sim_devices')::int > 100000 THEN
        RAISE EXCEPTION 'SIM_DEVICES must be a whole number from 1 to 100000, got "%"', current_setting('pulsesync.sim_devices');
    END IF;
    -- Lower-case letters, digits and hyphens, so simulated IDs can't take
    -- the shape of real ones.
    IF current_setting('pulsesync.sim_prefix') !~ '^[a-z0-9][a-z0-9-]{0,31}$' THEN
        RAISE EXCEPTION 'SIM_PREFIX must be 1 to 32 lower-case letters, digits and hyphens, starting with a letter or digit, got "%"', current_setting('pulsesync.sim_prefix');
    END IF;
    IF current_setting('pulsesync.sim_wards') !~ '^[1-9][0-9]?$' THEN
        RAISE EXCEPTION 'SIM_WARDS must be a whole number from 1 to 99, got "%"', current_setting('pulsesync.sim_wards');
    END IF;
END
$$;

CREATE TEMP TABLE sim ON COMMIT DROP AS
SELECT
    format('%s-pat-%s', :'prefix', lpad(i::text, greatest(5, length(i::text)), '0')) AS patient_id,
    format('%s-dev-%s', :'prefix', lpad(i::text, greatest(5, length(i::text)), '0')) AS device_id,
    format('%s-ward-%s', :'prefix', lpad(w::text, 2, '0')) AS ward,
    i
FROM generate_series(1, :'n'::int) AS i,
    LATERAL (SELECT (i - 1) % :'wards'::int + 1 AS w) AS ward;

INSERT INTO patients (id, display_name, ward)
SELECT patient_id, format('Simulated patient %s', i), ward FROM sim
ON CONFLICT (id) DO NOTHING;

-- Patients seeded before wards were (or given none since) get one too.
UPDATE patients p SET ward = sim.ward
FROM sim
WHERE p.id = sim.patient_id AND p.ward IS NULL;

INSERT INTO devices (id, patient_id)
SELECT device_id, patient_id FROM sim
ON CONFLICT (id) DO NOTHING;

COMMIT;
