"""Build requested AIS indicators from Silver Parquet and persist Gold in PostgreSQL."""

from __future__ import annotations

import json
import logging
from datetime import date

import duckdb
import psycopg

from ais_pipeline.config import Settings
from ais_pipeline.storage.lake import Lake

log = logging.getLogger(__name__)


def calculate_and_store(con: duckdb.DuckDBPyConnection, lake: Lake, settings: Settings) -> dict:
    log.info(
        "[SILVER_TO_GOLD][STARTED] date_start=%s date_end=%s",
        settings.start_date, settings.end_date,
    )
    files = lake.uri("silver", "date=*", "*.parquet")
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW silver_positions AS "
        f"SELECT * FROM read_parquet('{files}', hive_partitioning=true)"
    )
    con.execute("""
      CREATE OR REPLACE TEMP VIEW intervals AS
      SELECT *, lag(base_date_time) OVER w previous_ts,
        lag(longitude) OVER w previous_lon, lag(latitude) OVER w previous_lat,
        lag(sog) OVER w previous_sog, lag(status) OVER w previous_status
      FROM silver_positions WINDOW w AS (PARTITION BY mmsi ORDER BY base_date_time)
    """)
    con.execute("""
      CREATE OR REPLACE TEMP VIEW measured AS
      SELECT *, date_diff('second', previous_ts, base_date_time) duration_s,
        CASE WHEN previous_ts IS NULL THEN 0 ELSE 2 * 6371 * asin(sqrt(
          pow(sin(radians(latitude-previous_lat)/2),2) +
          cos(radians(previous_lat))*cos(radians(latitude)) *
          pow(sin(radians(longitude-previous_lon)/2),2))) END distance_km,
        CASE WHEN status = 5 THEN 'quai'
             WHEN status = 1 THEN 'mouillage'
             WHEN sog < 0.5 THEN 'quai'
             WHEN sog >= 0.5 THEN 'mouvement' ELSE 'inconnu' END state
      FROM intervals
    """)
    quality_paths = lake.fs.glob(lake.path("silver", "date=*", "_quality.json"))
    quality_rows = [json.loads(lake.read_text(path)) for path in quality_paths]
    total_read = sum(p["rows_read"] for p in quality_rows)
    valid_rows = sum(p["valid_rows"] for p in quality_rows)
    quality_pct = 100.0 * valid_rows / total_read if total_read else 0.0
    counts = con.execute(
        "SELECT mmsi, count(*) points FROM silver_positions GROUP BY mmsi ORDER BY points DESC"
    ).fetchall()
    tops = con.execute("""
      SELECT mmsi, sum(distance_km) distance_km FROM measured
      WHERE duration_s BETWEEN 1 AND 1800 AND distance_km <= duration_s * 189.274 / 3600
      GROUP BY mmsi ORDER BY distance_km DESC LIMIT 5
    """).fetchall()
    dwell = con.execute("""
      SELECT coalesce(
               sum(duration_s) FILTER (WHERE state='quai' AND duration_s BETWEEN 1 AND 1800), 0
             ),
             coalesce(
               sum(duration_s) FILTER (
                 WHERE state='mouvement' AND duration_s BETWEEN 1 AND 1800
               ), 0
             )
      FROM measured
    """).fetchone()
    by_vessel = con.execute("""
      SELECT mmsi, any_value(vessel_name) vessel_name, any_value(imo) imo,
        count(*) point_count,
        coalesce(sum(distance_km) FILTER (
          WHERE duration_s BETWEEN 1 AND 1800
            AND distance_km <= duration_s * 189.274 / 3600
        ), 0) distance_km,
        coalesce(sum(duration_s) FILTER (
          WHERE state='quai' AND duration_s BETWEEN 1 AND 1800
        ), 0) quay_seconds,
        coalesce(sum(duration_s) FILTER (
          WHERE state='mouvement' AND duration_s BETWEEN 1 AND 1800
        ), 0) moving_seconds
      FROM measured GROUP BY mmsi
    """).fetchall()
    quality = {
        "rows_read": int(total_read),
        "valid_rows": int(valid_rows),
        "valid_percentage": round(quality_pct, 2),
    }
    quality["rejected_by_rule"] = {
        rule: sum(p.get("rejected_by_rule", {}).get(rule, 0) for p in quality_rows)
        for rule in sorted({rule for p in quality_rows for rule in p.get("rejected_by_rule", {})})
    }
    result = {
      "total_quay_hours": round(dwell[0] / 3600, 2),
      "total_moving_hours": round(dwell[1] / 3600, 2),
      "top_5_distance_km": [{"mmsi": row[0], "distance_km": round(row[1], 2)} for row in tops],
      "valid_data_percentage": quality["valid_percentage"],
      "data_quality": quality,
      "points_per_vessel": [{"mmsi": row[0], "points": row[1]} for row in counts],
    }
    log.info(
        "[KPI_SUMMARY][SUCCESS] vessels=%s top5_count=%s valid_percentage=%s",
        len(by_vessel), len(tops), quality["valid_percentage"],
    )
    position_cursor = con.execute(
        """SELECT mmsi,base_date_time,longitude,latitude,sog,cog,status
           FROM silver_positions
           WHERE event_date BETWEEN ? AND ?
           ORDER BY base_date_time""",
        [settings.start_date, settings.end_date],
    )
    log.info("[GOLD_POSTGRES][STARTED] period=%s..%s", settings.start_date, settings.end_date)
    with psycopg.connect(settings.postgres_dsn) as db:
      with db.cursor() as cur:
        cur.execute(
            "DELETE FROM vessel_daily_stats WHERE event_date BETWEEN %s AND %s",
            (settings.start_date, settings.end_date),
        )
        cur.execute(
            "DELETE FROM fact_position WHERE base_date_time::date BETWEEN %s AND %s",
            (settings.start_date, settings.end_date),
        )
        for mmsi, name, imo, _points, _km, _quay_s, _move_s in by_vessel:
            cur.execute(
                """INSERT INTO dim_vessel(mmsi,vessel_name,imo) VALUES (%s,%s,%s)
                   ON CONFLICT(mmsi) DO UPDATE
                   SET vessel_name=excluded.vessel_name, imo=excluded.imo""",
                (mmsi, name, imo),
            )
        while batch := position_cursor.fetchmany(20000):
            cur.executemany(
                """INSERT INTO fact_position
                   (mmsi,base_date_time,longitude,latitude,sog,cog,status)
                   VALUES (%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT(mmsi,base_date_time) DO UPDATE SET
                   longitude=excluded.longitude,latitude=excluded.latitude,
                   sog=excluded.sog,cog=excluded.cog,status=excluded.status""",
                batch,
            )
        log.info("[DAILY_AGGREGATION][STARTED]")
        daily = con.execute("""
          SELECT mmsi,event_date,count(*) points,
            coalesce(sum(distance_km) FILTER (
              WHERE duration_s BETWEEN 1 AND 1800
                AND distance_km <= duration_s * 189.274 / 3600
            ), 0) distance_km,
            coalesce(sum(duration_s) FILTER (
              WHERE state='quai' AND duration_s BETWEEN 1 AND 1800
            ), 0) quay_s,
            coalesce(sum(duration_s) FILTER (
              WHERE state='mouvement' AND duration_s BETWEEN 1 AND 1800
            ), 0) move_s
          FROM measured GROUP BY mmsi,event_date
        """).fetchall()
        log.info("[DAILY_AGGREGATION][SUCCESS] rows=%s", len(daily))
        cur.executemany(
            """INSERT INTO vessel_daily_stats
               (mmsi,event_date,point_count,distance_km,quay_seconds,moving_seconds)
               VALUES (%s,%s,%s,%s,%s,%s)
               ON CONFLICT(mmsi,event_date) DO UPDATE SET
               point_count=excluded.point_count, distance_km=excluded.distance_km,
               quay_seconds=excluded.quay_seconds, moving_seconds=excluded.moving_seconds""",
            daily,
        )
        period_quality = [
            report
            for report in quality_rows
            if settings.start_date.isoformat()
            <= report.get("day", "")
            <= settings.end_date.isoformat()
        ]
        cur.execute(
            "DELETE FROM data_quality_report WHERE report_date BETWEEN %s AND %s",
            (settings.start_date, settings.end_date),
        )
        for report in period_quality:
            rows_read = int(report["rows_read"])
            valid_rows = int(report["valid_rows"])
            valid_pct = round(100.0 * valid_rows / rows_read, 2) if rows_read else 0.0
            cur.execute(
                """INSERT INTO data_quality_report
                   (report_date,rows_read,valid_rows,valid_percentage,details)
                   VALUES (%s,%s,%s,%s,%s)""",
                (
                    date.fromisoformat(report["day"]),
                    rows_read,
                    valid_rows,
                    valid_pct,
                    json.dumps(report),
                ),
            )
        cur.execute(
            """INSERT INTO pipeline_runs(start_date,end_date,status,summary)
               VALUES (%s,%s,'success',%s)""",
            (settings.start_date, settings.end_date, json.dumps(result)),
        )
    log.info(
        "[GOLD_POSTGRES][SUCCESS] vessels=%s daily_stats=%s",
        len(by_vessel), len(daily),
    )
    log.info("[GOLD_JSON][STARTED] path=%s", lake.path("gold", "kpis.json"))
    lake.write_text(
        lake.path("gold", "kpis.json"),
        json.dumps(result, ensure_ascii=False, indent=2),
    )
    log.info("[GOLD_JSON][SUCCESS] path=%s", lake.path("gold", "kpis.json"))
    log.info("[SILVER_TO_GOLD][SUCCESS] period=%s..%s", settings.start_date, settings.end_date)
    return result
