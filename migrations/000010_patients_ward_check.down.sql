-- Patients moved from a '' ward to no ward stay there.
ALTER TABLE patients DROP CONSTRAINT IF EXISTS patients_ward_length;
