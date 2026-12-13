-- CREATE TABLE IF NOT EXISTS cannot upgrade the original snapshot key.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'weather_forecasts'::regclass
          AND contype = 'p'
          AND pg_get_constraintdef(oid) =
              'PRIMARY KEY (city, weather_time_local, timezone, data_type, fetched_at_utc)'
    ) THEN
        RAISE EXCEPTION 'Unexpected weather key. Review the older database migration in the README before continuing.';
    END IF;
END $$;
