-- Removes the default thresholds seeded by the up migration, unless they've
-- been changed since.
DELETE FROM thresholds t
USING (VALUES
    ('SPO2',        'CRITICAL', 90::double precision, NULL::double precision, 0),
    ('SPO2',        'WARNING',  94,                   NULL,                   30),
    ('HEART_RATE',  'CRITICAL', 40,                   150,                    0),
    ('HEART_RATE',  'WARNING',  50,                   120,                    30),
    ('TEMPERATURE', 'CRITICAL', 35,                   39.5,                   0),
    ('TEMPERATURE', 'WARNING',  36,                   38,                     60)
) AS d (metric, severity, min_value, max_value, window_seconds)
WHERE t.patient_id IS NULL
  AND t.metric = d.metric
  AND t.severity = d.severity
  AND t.window_seconds = d.window_seconds
  AND t.min_value IS NOT DISTINCT FROM d.min_value
  AND t.max_value IS NOT DISTINCT FROM d.max_value;
