-- Ward default thresholds (#46). A row with a ward (and no patient_id)
-- replaces the global default with the same metric, severity and
-- window_seconds for every patient on that ward; a patient's own row still
-- replaces either. Rows with neither stay the global defaults.
ALTER TABLE thresholds
    ADD COLUMN ward text CHECK (length(ward) BETWEEN 1 AND 128),
    ADD CONSTRAINT thresholds_patient_or_ward CHECK (patient_id IS NULL OR ward IS NULL),
    DROP CONSTRAINT thresholds_patient_id_metric_severity_window_seconds_key,
    ADD CONSTRAINT thresholds_rule_key UNIQUE NULLS NOT DISTINCT (patient_id, ward, metric, severity, window_seconds);

CREATE INDEX thresholds_ward_idx ON thresholds (ward) WHERE ward IS NOT NULL;

-- Ward changes are audited like patient overrides: each row is about one
-- patient or one ward. As with patient_id, ward has no reference, so the
-- trail outlives the ward's patients.
ALTER TABLE threshold_changes
    ALTER COLUMN patient_id DROP NOT NULL,
    ADD COLUMN ward text CHECK (length(ward) BETWEEN 1 AND 128),
    ADD CONSTRAINT threshold_changes_patient_or_ward CHECK ((patient_id IS NULL) <> (ward IS NULL));

CREATE INDEX threshold_changes_ward_idx ON threshold_changes (ward, changed_at DESC) WHERE ward IS NOT NULL;

-- A patient's rules depend on their ward, so the stream workers reload as
-- soon as a patient joins or changes ward, however that happens, through the
-- same channel threshold edits use. Notifications are sent on commit, and
-- Postgres sends a transaction's identical ones once.
CREATE FUNCTION notify_patient_ward_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('thresholds_changed', '');
    RETURN NULL;
END;
$$;

CREATE TRIGGER patients_ward_inserted AFTER INSERT ON patients
    FOR EACH ROW WHEN (NEW.ward IS NOT NULL)
    EXECUTE FUNCTION notify_patient_ward_changed();

CREATE TRIGGER patients_ward_updated AFTER UPDATE OF ward ON patients
    FOR EACH ROW WHEN (OLD.ward IS DISTINCT FROM NEW.ward)
    EXECUTE FUNCTION notify_patient_ward_changed();
