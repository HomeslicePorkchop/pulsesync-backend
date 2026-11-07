-- Default alert thresholds (#7): rows with patient_id NULL apply to every
-- patient, and a patient's row with the same metric, severity and
-- window_seconds overrides one. Instant rules (window_seconds 0) check each
-- reading; windowed rules check the average over the window, which must be no
-- longer than the stream workers' WORKERS_WINDOW (default 60 s). An alert
-- fires when the value is below min_value or above max_value.
--
-- The simulator's healthy ranges (heart rate 55-100, SpO2 94-100, temperature
-- 36.1-37.5) never cross these, and one injected critical frame (SpO2 82-86)
-- crosses only the SpO2 CRITICAL rule. Existing rows are left as they are.
INSERT INTO thresholds (patient_id, metric, severity, min_value, max_value, window_seconds) VALUES
    (NULL, 'SPO2',        'CRITICAL', 90,   NULL, 0),
    (NULL, 'SPO2',        'WARNING',  94,   NULL, 30),
    (NULL, 'HEART_RATE',  'CRITICAL', 40,   150,  0),
    (NULL, 'HEART_RATE',  'WARNING',  50,   120,  30),
    (NULL, 'TEMPERATURE', 'CRITICAL', 35,   39.5, 0),
    (NULL, 'TEMPERATURE', 'WARNING',  36,   38,   60)
ON CONFLICT (patient_id, metric, severity, window_seconds) DO NOTHING;
