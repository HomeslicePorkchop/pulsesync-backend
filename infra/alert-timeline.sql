-- One alert's timeline, hop by hop (#11): make alert-timeline [ALERT_ID=<id>],
-- the latest dispatched threshold alert by default. Device disconnect alerts
-- (#13) have no consumed_at, and their sent_at is the device's last frame,
-- so their timeline includes the silence; they're shown only by ID. The backend's hops come from
-- alert_hops; received_at from each phone's receipt (alert_receipts), one row
-- per recipient that reported. sent_at is the simulator's clock and
-- received_at the phone's, so their gaps include any clock offset (see
-- infra/README.md, "Clock synchronisation").
\set ON_ERROR_STOP on
\pset footer off

SELECT coalesce((SELECT alert_id FROM alert_hops
    WHERE alert_id = :'id' OR (:'id' = '' AND consumed_at IS NOT NULL
      AND dispatched_at = (SELECT max(dispatched_at) FROM alert_hops WHERE consumed_at IS NOT NULL))
    LIMIT 1), '') AS alert,
  EXISTS (SELECT 1 FROM alert_hops) AS any_alerts \gset
SELECT :'alert' <> '' AS found, :'id' = '' AS latest \gset
\if :found
\else
  \if :latest
    \if :any_alerts
      \warn 'No threshold alert in alert_hops; pass ALERT_ID=<id> for a device disconnect alert.'
    \else
      \warn 'alert_hops is empty: the alert service records each alert it dispatches.'
    \endif
  \elif :any_alerts
    \warn 'No alert' :'id' 'in alert_hops.'
  \else
    \warn 'alert_hops is empty: the alert service records each alert it dispatches.'
  \endif
  \set VERBOSITY terse
  DO $$ BEGIN RAISE EXCEPTION 'alert not found'; END $$;
\endif
\echo Alert :alert

WITH h AS (SELECT * FROM alert_hops WHERE alert_id = :'alert'),
hops (n, hop, user_id, delivery, at, previous) AS (
    SELECT 1, 'sent_at', NULL, NULL, sent_at, NULL::timestamptz FROM h
    UNION ALL SELECT 2, 'ingested_at', NULL, NULL, ingested_at, sent_at FROM h
    UNION ALL SELECT 3, 'consumed_at', NULL, NULL, consumed_at, ingested_at FROM h
    UNION ALL SELECT 4, 'detected_at', NULL, NULL, detected_at, consumed_at FROM h
    UNION ALL SELECT 5, 'dispatched_at', NULL, NULL, dispatched_at, detected_at FROM h
    UNION ALL
    SELECT 6, 'received_at', r.user_id, r.delivery, r.received_at, h.dispatched_at
    FROM alert_receipts r CROSS JOIN h WHERE r.alert_id = h.alert_id
)
SELECT hop, user_id, delivery, at,
    round((extract(epoch FROM at - previous) * 1000)::numeric, 1) AS since_previous_ms,
    round((extract(epoch FROM at - (SELECT sent_at FROM h)) * 1000)::numeric, 1) AS since_sent_ms
FROM hops
ORDER BY n, at;
