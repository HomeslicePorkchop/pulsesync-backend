-- When each alert passed each hop on the backend (#11): the triggering
-- frame's sent_at (the simulator's clock), ingested_at, consumed_at,
-- detected_at, and when the alert service dispatched it. Written by the alert
-- service before an alert's pushes, so a receipt (alert_receipts, the phone's
-- received_at) finds its alert's row. pushed is set once its pushes have
-- gone out: an alert dispatched again takes the new dispatched_at only while
-- it's unset, as no phone got the earlier attempt. Only timestamps, with no
-- patient or reading, so it holds nothing about the patient beyond when an
-- alert happened. alert_id has the workers' format, which the alert service
-- checks before dispatching.
CREATE TABLE alert_hops (
    alert_id      text PRIMARY KEY CHECK (alert_id ~ '^[0-9a-f]{32}$'),
    sent_at       timestamptz,
    ingested_at   timestamptz,
    consumed_at   timestamptz,
    detected_at   timestamptz,
    dispatched_at timestamptz NOT NULL,
    pushed        boolean NOT NULL DEFAULT false,
    recorded_at   timestamptz NOT NULL DEFAULT now()
);
