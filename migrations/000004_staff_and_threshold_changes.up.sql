-- Who may use the read/config API (#12), and an audit trail of threshold
-- edits (dashboard #4).

-- The API's allowlist. uid is the Firebase Auth user ID (the ID token's sub),
-- which never changes; email is only for display and is never used to decide
-- access. A valid token from a user not listed here gets 403. Viewers can
-- read everything and stream live data; clinicians can also edit thresholds.
CREATE TABLE staff (
    uid        text PRIMARY KEY CHECK (length(uid) BETWEEN 1 AND 128),
    email      text NOT NULL,
    role       text NOT NULL CHECK (role IN ('viewer', 'clinician')),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- One row per change to a patient's threshold override, written in the same
-- transaction as the change. old_* are the bounds in force before (the
-- default's, if there was no override); new_* are those in force after (the
-- default's again, for a reset). The editor's email and role are copied in,
-- and patient_id has no foreign key, so the trail outlives both the staff row
-- and the patient.
CREATE TABLE threshold_changes (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_id     text NOT NULL,
    metric         text NOT NULL,
    severity       text NOT NULL,
    window_seconds integer NOT NULL,
    action         text NOT NULL CHECK (action IN ('set', 'reset')),
    old_min        double precision,
    old_max        double precision,
    new_min        double precision,
    new_max        double precision,
    changed_by     text NOT NULL,
    changed_by_email text NOT NULL,
    changed_by_role  text NOT NULL,
    changed_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX threshold_changes_patient_idx ON threshold_changes (patient_id, changed_at DESC);
