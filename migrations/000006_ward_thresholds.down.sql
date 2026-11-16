-- Ward audit rows record who changed clinical thresholds; rolling back would
-- delete them, so it's refused until they've been archived and removed.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM threshold_changes WHERE ward IS NOT NULL) THEN
        RAISE EXCEPTION 'threshold_changes has ward audit rows: archive them, delete them, then roll back 000006';
    END IF;
END
$$;

DROP TRIGGER IF EXISTS patients_ward_updated ON patients;
DROP TRIGGER IF EXISTS patients_ward_inserted ON patients;
DROP FUNCTION IF EXISTS notify_patient_ward_changed();

DROP INDEX IF EXISTS threshold_changes_ward_idx;
ALTER TABLE threshold_changes
    DROP CONSTRAINT IF EXISTS threshold_changes_patient_or_ward,
    DROP COLUMN IF EXISTS ward,
    ALTER COLUMN patient_id SET NOT NULL;

-- Ward defaults can't be kept without the column.
DELETE FROM thresholds WHERE ward IS NOT NULL;
DROP INDEX IF EXISTS thresholds_ward_idx;
ALTER TABLE thresholds
    DROP CONSTRAINT IF EXISTS thresholds_rule_key,
    DROP CONSTRAINT IF EXISTS thresholds_patient_or_ward,
    DROP COLUMN IF EXISTS ward,
    ADD CONSTRAINT thresholds_patient_id_metric_severity_window_seconds_key UNIQUE NULLS NOT DISTINCT (patient_id, metric, severity, window_seconds);
