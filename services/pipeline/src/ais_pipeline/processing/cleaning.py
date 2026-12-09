"""Validation and Bronze to Silver conversion with DuckDB."""

from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path

import duckdb

from ais_pipeline.storage.lake import Lake

log = logging.getLogger(__name__)


def transform_day(con: duckdb.DuckDBPyConnection, lake: Lake, day: date, work_dir: Path) -> dict:
    """Validate a Bronze day, quarantine rejected rows, and write analytic Parquet."""
    bronze = lake.uri("bronze", f"date={day:%Y-%m-%d}", f"ais-{day:%Y-%m-%d}.csv.zst")
    log.info("[BRONZE_TO_SILVER][STARTED] date=%s source=%s", day, bronze)
    silver_dir = work_dir / "silver" / f"date={day:%Y-%m-%d}"
    quarantine_dir = work_dir / "quarantine" / f"date={day:%Y-%m-%d}"
    silver_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    quoted_bronze = "'" + bronze.replace("'", "''") + "'"
    con.execute("""
        CREATE OR REPLACE TEMP VIEW raw_rows AS
        SELECT * FROM read_csv(""" + quoted_bronze + """, compression='zstd', header=true,
          all_varchar=true, hive_partitioning=false, nullstr=['', 'NaN', 'nan'])
    """)
    con.execute("""
        CREATE OR REPLACE TEMP VIEW normalized AS
        SELECT try_cast(mmsi AS BIGINT) mmsi, try_cast(base_date_time AS TIMESTAMP) base_date_time,
          try_cast(longitude AS DOUBLE) longitude, try_cast(latitude AS DOUBLE) latitude,
          try_cast(sog AS DOUBLE) sog, try_cast(cog AS DOUBLE) cog,
          try_cast(heading AS DOUBLE) heading,
          vessel_name, imo, call_sign, try_cast(vessel_type AS INTEGER) vessel_type,
          try_cast(status AS DOUBLE) status, try_cast(length AS DOUBLE) length,
          try_cast(width AS DOUBLE) width, try_cast(draft AS DOUBLE) draft,
          try_cast(cargo AS DOUBLE) cargo, transceiver, sog AS raw_sog
        FROM raw_rows
    """)
    con.execute("""
        CREATE OR REPLACE TEMP VIEW checked AS
        SELECT *, CASE
          WHEN mmsi IS NULL OR mmsi < 100000000 OR mmsi > 999999999 THEN 'invalid_mmsi'
          WHEN latitude IS NULL OR latitude < -90 OR latitude > 90 THEN 'invalid_latitude'
          WHEN longitude IS NULL OR longitude < -180 OR longitude > 180 THEN 'invalid_longitude'
          WHEN raw_sog IS NOT NULL AND (sog IS NULL OR sog < 0 OR sog > 102.2) THEN 'invalid_speed'
          WHEN base_date_time IS NULL THEN 'invalid_timestamp'
          WHEN row_number() OVER (
            PARTITION BY mmsi, base_date_time ORDER BY vessel_name
          ) > 1 THEN 'duplicate_position'
          ELSE NULL END AS reject_reason
        FROM normalized
    """)
    quarantine_path = (quarantine_dir / "part-000.parquet").as_posix()
    silver_path = (silver_dir / "part-000.parquet").as_posix()
    con.execute(
        f"COPY (SELECT *, reject_reason FROM checked "
        f"WHERE reject_reason IS NOT NULL) TO '{quarantine_path}' (FORMAT PARQUET)"
    )
    # Keep operationally relevant vessel categories; null type is kept for later enrichment.
    con.execute(f"""
        COPY (
          SELECT mmsi, base_date_time, longitude, latitude, sog, cog, heading,
                 vessel_name, imo, call_sign, vessel_type, CAST(status AS INTEGER) status,
                 length, width, draft, CAST(cargo AS INTEGER) cargo, transceiver,
                 CAST(base_date_time AS DATE) event_date
          FROM checked
          WHERE reject_reason IS NULL
          ORDER BY mmsi, base_date_time
        ) TO '{silver_path}' (FORMAT PARQUET)
    """)
    counts = con.execute("""
        SELECT count(*) total, count(*) FILTER (WHERE reject_reason IS NULL) valid,
               count(*) FILTER (WHERE reject_reason IS NOT NULL) rejected
        FROM checked
    """).fetchone()
    rejected_by_rule = dict(con.execute("""
        SELECT reject_reason, count(*) FROM checked
        WHERE reject_reason IS NOT NULL GROUP BY reject_reason
    """).fetchall())
    log.info(
        "[BRONZE_TO_SILVER][ROWS] date=%s read=%s kept=%s quarantined=%s rejected_by_rule=%s",
        day, counts[0], counts[1], counts[2], rejected_by_rule,
    )
    log.info(
        "[QUARANTINE_STORAGE][STARTED] date=%s path=%s",
        day, lake.path("quarantine", f"date={day:%Y-%m-%d}", "part-000.parquet"),
    )
    try:
        lake.upload(
            quarantine_dir / "part-000.parquet",
            lake.path("quarantine", f"date={day:%Y-%m-%d}", "part-000.parquet"),
        )
    except Exception:
        log.exception(
            "[QUARANTINE_STORAGE][FAILED] date=%s path=%s",
            day, lake.path("quarantine", f"date={day:%Y-%m-%d}", "part-000.parquet"),
        )
        raise
    log.info(
        "[QUARANTINE_STORAGE][SUCCESS] date=%s path=%s",
        day, lake.path("quarantine", f"date={day:%Y-%m-%d}", "part-000.parquet"),
    )
    log.info(
        "[SILVER_STORAGE][STARTED] date=%s path=%s",
        day, lake.path("silver", f"date={day:%Y-%m-%d}", "part-000.parquet"),
    )
    try:
        lake.upload(
            silver_dir / "part-000.parquet",
            lake.path("silver", f"date={day:%Y-%m-%d}", "part-000.parquet"),
        )
    except Exception:
        log.exception(
            "[SILVER_STORAGE][FAILED] date=%s path=%s",
            day, lake.path("silver", f"date={day:%Y-%m-%d}", "part-000.parquet"),
        )
        raise
    log.info(
        "[SILVER_STORAGE][SUCCESS] date=%s path=%s",
        day, lake.path("silver", f"date={day:%Y-%m-%d}", "part-000.parquet"),
    )
    quality = {
        "day": day.isoformat(), "rows_read": counts[0], "valid_rows": counts[1],
        "rejected_rows": counts[2], "rejected_by_rule": rejected_by_rule,
    }
    quality_path = lake.path("silver", f"date={day:%Y-%m-%d}", "_quality.json")
    try:
        lake.write_text(quality_path, json.dumps(quality))
    except Exception:
        log.exception("[SILVER_QUALITY_MANIFEST][FAILED] date=%s path=%s", day, quality_path)
        raise
    log.info("[SILVER_QUALITY_MANIFEST][SUCCESS] date=%s path=%s", day, quality_path)
    log.info(
        "[BRONZE_TO_SILVER][SUCCESS] date=%s kept=%s quarantined=%s",
        day,
        counts[1],
        counts[2],
    )
    return quality
