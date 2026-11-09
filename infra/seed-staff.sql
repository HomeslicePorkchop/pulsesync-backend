-- Adds a user to the API's staff allowlist (#12), or changes their role.
-- uid is the user's Firebase UID (Firebase console: Authentication → Users).
--
-- Run with `make seed-staff STAFF_UID=... STAFF_EMAIL=... [STAFF_ROLE=clinician|viewer]`.

\set ON_ERROR_STOP on

INSERT INTO staff (uid, email, role)
VALUES (:'uid', :'email', :'role')
ON CONFLICT (uid) DO UPDATE SET email = EXCLUDED.email, role = EXCLUDED.role;
