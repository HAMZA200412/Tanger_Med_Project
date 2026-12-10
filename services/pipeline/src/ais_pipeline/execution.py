"""Shared daily ingestion steps for the CLI and Prefect flows."""

from __future__ import annotations

import logging
import re
from datetime import date, timedelta

import psycopg

from ais_pipeline.analytics.kpis import calculate_and_store
from ais_pipeline.config import Settings
from ais_pipeline.ingestion.downloader import download_range
from ais_pipeline.ingestion.reader import inspect_bronze_day
from ais_pipeline.processing.cleaning import transform_day
from ais_pipeline.storage.duckdb_client import connect
from ais_pipeline.storage.lake import Lake

log = logging.getLogger(__name__)


class AISFileUnavailableError(RuntimeError):
    """The requested NOAA daily file is not available yet."""


def day_settings(settings: Settings, day: date) -> Settings:
    return settings.model_copy(update={"start_date": day, "end_date": day})


def date_has_successful_run(postgres_dsn: str, day: date) -> bool:
    """Return whether a successful Gold run covers this event date."""
    with psycopg.connect(postgres_dsn) as db, db.cursor() as cur:
        cur.execute(
            """SELECT EXISTS (
                   SELECT 1 FROM pipeline_runs
                   WHERE status = 'success' AND start_date <= %s AND end_date >= %s
               )""",
            (day, day),
        )
        return bool(cur.fetchone()[0])


def latest_bronze_date(settings: Settings) -> date | None:
    """Return the latest complete raw day (data file plus manifest) in Bronze."""
    lake = Lake(settings)
    paths = lake.fs.glob(lake.path("bronze", "date=*", "ais-*.csv.zst"))
    dates: list[date] = []
    for path in paths:
        match = re.search(r"date=(\d{4}-\d{2}-\d{2})/ais-\d{4}-\d{2}-\d{2}\.csv\.zst$", path)
        if not match:
            continue
        day = date.fromisoformat(match.group(1))
        manifest = lake.path("bronze", f"date={day:%Y-%m-%d}", "_manifest.json")
        if lake.exists(manifest):
            dates.append(day)
    return max(dates) if dates else None


def download_bronze_day(day: date, settings: Settings) -> dict:
    day_config = day_settings(settings, day)
    lake = Lake(day_config)
    results = download_range(day_config, lake)
    if not results:
        raise AISFileUnavailableError(f"Aucun fichier NOAA disponible pour {day}")
    result = results[0]
    return {
        "day": result.day,
        "status": result.status,
        "lake_path": result.lake_path,
        "size_bytes": result.size_bytes,
    }


def transform_bronze_day(day: date, settings: Settings) -> dict:
    day_config = day_settings(settings, day)
    lake = Lake(day_config)
    con = connect(day_config)
    try:
        report = inspect_bronze_day(day, lake, con)
        transform_day(con, lake, day, day_config.work_dir)
        return report
    finally:
        con.close()


def store_gold_day(day: date, settings: Settings) -> dict:
    day_config = day_settings(settings, day)
    lake = Lake(day_config)
    con = connect(day_config)
    try:
        result = calculate_and_store(con, lake, day_config)
        points = [item["points"] for item in result["points_per_vessel"]]
        return {
            "total_quay_hours": result["total_quay_hours"],
            "total_moving_hours": result["total_moving_hours"],
            "valid_data_percentage": result["valid_data_percentage"],
            "vessel_count": len(points),
            "points_total": sum(points),
            "top_5_distance_km": result["top_5_distance_km"],
        }
    finally:
        con.close()


def process_day(day: date, settings: Settings) -> str:
    """Run one date unless pipeline_runs already records it as successful."""
    if date_has_successful_run(settings.postgres_dsn, day):
        log.info("[PIPELINE_DAY][SKIPPED] date=%s reason=already_successful", day)
        return "skipped"

    log.info("[PIPELINE_DAY][STARTED] date=%s", day)
    try:
        bronze = download_bronze_day(day, settings)
        log.info(
            "[PIPELINE_DAY][BRONZE_READY] date=%s status=%s path=%s",
            day,
            bronze["status"],
            bronze["lake_path"],
        )
        report = transform_bronze_day(day, settings)
        log.info(
            "[PIPELINE_DAY][SILVER_READY] date=%s rows=%s vessels=%s",
            day,
            report["row_count"],
            report["vessel_count"],
        )
        kpis = store_gold_day(day, settings)
        log.info(
            "[KPI_SUMMARY] date=%s quai_h=%.2f mouvement_h=%.2f validite_pct=%.2f "
            "navires=%d points_total=%d",
            day,
            kpis["total_quay_hours"],
            kpis["total_moving_hours"],
            kpis["valid_data_percentage"],
            kpis["vessel_count"],
            kpis["points_total"],
        )
        log.info(
            "[PIPELINE_DAY][SUCCESS] date=%s valid_percentage=%s",
            day,
            kpis["valid_data_percentage"],
        )
    except Exception:
        log.exception("[PIPELINE_DAY][FAILED] date=%s", day)
        raise
    return "success"


def run_manual_range(settings: Settings) -> list[dict[str, str]]:
    """Process exactly the configured manual dates, skipping successful dates."""
    results = []
    day = settings.start_date
    while day <= settings.end_date:
        results.append({"date": day.isoformat(), "status": process_day(day, settings)})
        day += timedelta(days=1)
    return results
