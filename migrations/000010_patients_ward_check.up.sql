-- A patient's ward is a name of 1 to 128 bytes, or NULL for no ward (#64):
-- the API takes ward names of at most 128 bytes (path parameters, follows,
-- live subscriptions), so a longer one would be listed by GET /v1/wards but
-- unusable. thresholds, threshold_changes and follows count characters, but
-- the API only writes names it already took. The API also refuses control
-- and formatting characters in ward names; that isn't checked here. A '' ward couldn't
-- be filtered on (?ward= means every ward) or counted as unassigned, so any
-- is moved to no ward first. That fires patients_ward_updated (000006), so
-- the stream workers reload their rules, which is harmless.
UPDATE patients SET ward = NULL WHERE ward = '';

ALTER TABLE patients ADD CONSTRAINT patients_ward_length CHECK (octet_length(ward) BETWEEN 1 AND 128);
