CREATE TABLE IF NOT EXISTS dim_vessel (
  mmsi BIGINT PRIMARY KEY CHECK (mmsi BETWEEN 100000000 AND 999999999),
  vessel_name TEXT, imo TEXT
);
CREATE TABLE IF NOT EXISTS fact_position (
  mmsi BIGINT NOT NULL REFERENCES dim_vessel(mmsi),
  base_date_time TIMESTAMP NOT NULL, longitude DOUBLE PRECISION NOT NULL,
  latitude DOUBLE PRECISION NOT NULL, sog REAL, cog REAL, status SMALLINT,
  PRIMARY KEY (mmsi, base_date_time)
);
CREATE INDEX IF NOT EXISTS ix_position_time ON fact_position(base_date_time);
CREATE TABLE IF NOT EXISTS vessel_daily_stats (
  mmsi BIGINT NOT NULL REFERENCES dim_vessel(mmsi), event_date DATE NOT NULL,
  point_count BIGINT NOT NULL, distance_km DOUBLE PRECISION NOT NULL DEFAULT 0,
  quay_seconds BIGINT NOT NULL DEFAULT 0, moving_seconds BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (mmsi,event_date)
);
CREATE TABLE IF NOT EXISTS data_quality_report (
  id BIGSERIAL PRIMARY KEY, report_date DATE NOT NULL, rows_read BIGINT NOT NULL,
  valid_rows BIGINT NOT NULL, valid_percentage DOUBLE PRECISION NOT NULL, details JSONB NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
  id BIGSERIAL PRIMARY KEY, started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  start_date DATE NOT NULL, end_date DATE NOT NULL, status TEXT NOT NULL, summary JSONB
);
