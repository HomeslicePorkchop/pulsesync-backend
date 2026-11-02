SELECT remove_retention_policy('telemetry', if_exists => true);
CALL remove_columnstore_policy('telemetry', if_exists => true);

-- Chunks already in the columnstore must be converted back before it can be
-- disabled. With up to 30 days compressed this takes time and disk space, and
-- holds locks on the chunks while it runs. Chunks already dropped by the
-- retention policy can't be restored.
DO $$
DECLARE
    c regclass;
BEGIN
    FOR c IN SELECT show_chunks('telemetry') LOOP
        CALL convert_to_rowstore(c, if_columnstore => true);
    END LOOP;
END
$$;

ALTER TABLE telemetry SET (timescaledb.enable_columnstore = false);
