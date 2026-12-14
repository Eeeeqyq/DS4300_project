-- Source system for Bluebikes trip history: Amazon RDS for PostgreSQL (Floci).
-- Columns match the CSV header one to one. Runs on every bootstrap, so every
-- statement is idempotent.

CREATE TABLE IF NOT EXISTS trips
(
    ride_id            VARCHAR(32),
    rideable_type      VARCHAR(32),
    started_at         TIMESTAMP(3),   -- Boston local time, as published
    ended_at           TIMESTAMP(3),
    start_station_name VARCHAR(255),
    start_station_id   VARCHAR(32),    -- kept exactly as published (some have trailing spaces)
    end_station_name   VARCHAR(255),
    end_station_id     VARCHAR(32),
    start_lat          DOUBLE PRECISION,
    start_lng          DOUBLE PRECISION,
    end_lat            DOUBLE PRECISION,
    end_lng            DOUBLE PRECISION,
    member_casual      VARCHAR(16)
);

-- One row per monthly CSV that has been loaded. A file already listed here is
-- skipped, so rerunning the bootstrap never loads a month twice.
CREATE TABLE IF NOT EXISTS load_log
(
    file_name VARCHAR(255) PRIMARY KEY,
    row_count BIGINT    NOT NULL,
    loaded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- etluser can connect and SELECT, nothing else (same pattern as the class repo).
DO
$$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'readonly') THEN
        CREATE ROLE readonly;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
        CREATE USER etluser WITH PASSWORD 'etlpassword';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE bluebikes TO readonly;
GRANT USAGE ON SCHEMA public TO readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO readonly;
GRANT readonly TO etluser;
