-- Who receives which patient's alerts (#9): caregivers' FCM tokens, and the
-- patients and wards each staff member follows.

-- fcm_tokens (000001) had no writer until now. Tie each token to a staff
-- member, so removing someone from staff stops their pushes too.
DELETE FROM fcm_tokens WHERE user_id NOT IN (SELECT uid FROM staff);
ALTER TABLE fcm_tokens
    ADD CONSTRAINT fcm_tokens_user_id_fkey FOREIGN KEY (user_id) REFERENCES staff (uid) ON DELETE CASCADE,
    ADD CONSTRAINT fcm_tokens_token_length CHECK (length(token) BETWEEN 1 AND 4096);

-- One row per patient or ward a staff member follows. A ward follow covers
-- whoever is in the ward when an alert is raised, so it's matched by name,
-- not expanded into patients. The mobile app's patient list (mobile #3) and
-- the alert service's recipients (#10) both come from here.
CREATE TABLE follows (
    user_id    text NOT NULL REFERENCES staff (uid) ON DELETE CASCADE,
    patient_id text REFERENCES patients (id) ON DELETE CASCADE,
    ward       text CHECK (length(ward) BETWEEN 1 AND 128),
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((patient_id IS NULL) <> (ward IS NULL)),
    UNIQUE NULLS NOT DISTINCT (user_id, patient_id, ward)
);

CREATE INDEX follows_patient_id_idx ON follows (patient_id) WHERE patient_id IS NOT NULL;
CREATE INDEX follows_ward_idx ON follows (ward) WHERE ward IS NOT NULL;
