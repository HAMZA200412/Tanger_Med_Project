"""Prefect flows for manual daily runs and scheduled archive progression."""

from __future__ import annotations

from datetime import date, timedelta

from prefect import flow, get_run_logger, task

from ais_pipeline.config import Settings
from ais_pipeline.execution import (
    date_has_successful_run,
    download_bronze_day,
    latest_bronze_date,
    store_gold_day,
    transform_bronze_day,
)


@task(name="Vérifier le succès Gold")
def check_day_success_task(day_text: str) -> bool:
    day = date.fromisoformat(day_text)
    settings = Settings()
    return date_has_successful_run(settings.postgres_dsn, day)


@task(name="Télécharger ou réutiliser Bronze")
def download_bronze_task(day_text: str) -> dict:
    logger = get_run_logger()
    logger.info("[NOAA_DOWNLOAD][STARTED] date=%s", day_text)
    result = download_bronze_day(date.fromisoformat(day_text), Settings())
    logger.info(
        "[BRONZE_STORAGE][SUCCESS] date=%s status=%s path=%s",
        day_text,
        result["status"],
        result["lake_path"],
    )
    return result


@task(name="Transformer Bronze vers Silver")
def transform_silver_task(day_text: str) -> dict:
    logger = get_run_logger()
    logger.info("[BRONZE_TO_SILVER][STARTED] date=%s", day_text)
    report = transform_bronze_day(date.fromisoformat(day_text), Settings())
    logger.info(
        "[BRONZE_TO_SILVER][SUCCESS] date=%s rows=%s vessels=%s",
        day_text,
        report["row_count"],
        report["vessel_count"],
    )
    return report


@task(name="Calculer et enregistrer Gold")
def store_gold_task(day_text: str) -> dict:
    logger = get_run_logger()
    logger.info("[SILVER_TO_GOLD][STARTED] date=%s", day_text)
    result = store_gold_day(date.fromisoformat(day_text), Settings())
    logger.info(
        "[SILVER_TO_GOLD][SUCCESS] date=%s vessels=%s valid_percentage=%s",
        day_text,
        result["vessel_count"],
        result["valid_data_percentage"],
    )
    return result


@flow(name="Traitement AIS par journée", log_prints=True)
def process_day_flow(day_text: str) -> str:
    """Run one date, or skip it when Gold already has a successful run."""
    logger = get_run_logger()
    day = date.fromisoformat(day_text)
    if check_day_success_task(day_text):
        logger.info("[PIPELINE_DAY][SKIPPED] date=%s reason=already_successful", day)
        return "skipped"

    logger.info("[PIPELINE_DAY][STARTED] date=%s", day)
    bronze = download_bronze_task(day_text)
    logger.info(
        "[PIPELINE_DAY][BRONZE_READY] date=%s status=%s path=%s",
        day,
        bronze["status"],
        bronze["lake_path"],
    )
    report = transform_silver_task(day_text)
    logger.info(
        "[PIPELINE_DAY][SILVER_READY] date=%s rows=%s vessels=%s",
        day,
        report["row_count"],
        report["vessel_count"],
    )
    kpis = store_gold_task(day_text)
    logger.info(
        "[PIPELINE_DAY][SUCCESS] date=%s valid_percentage=%s",
        day,
        kpis["valid_data_percentage"],
    )
    return "success"


@flow(name="AIS - lancement manuel", log_prints=True)
def manual_pipeline(start_date: str | None = None, end_date: str | None = None) -> list[dict]:
    """Use the provided dates, falling back to AIS_START_DATE/AIS_END_DATE."""
    overrides = {}
    if start_date is not None:
        overrides["start_date"] = date.fromisoformat(start_date)
    if end_date is not None:
        overrides["end_date"] = date.fromisoformat(end_date)
    settings = Settings(**overrides)
    logger = get_run_logger()
    logger.info(
        "[MANUAL_PIPELINE][STARTED] period=%s..%s",
        settings.start_date,
        settings.end_date,
    )

    results = []
    day = settings.start_date
    while day <= settings.end_date:
        status = process_day_flow(day.isoformat())
        results.append({"date": day.isoformat(), "status": status})
        day += timedelta(days=1)
    logger.info("[MANUAL_PIPELINE][SUCCESS] dates=%s", len(results))
    return results


@flow(name="AIS - progression quotidienne", log_prints=True, retries=3, retry_delay_seconds=300)
def scheduled_pipeline() -> list[dict]:
    """Process the latest incomplete Bronze day, then its next day."""
    settings = Settings()
    logger = get_run_logger()
    latest = latest_bronze_date(settings)

    if latest is None:
        candidates = [settings.start_date]
        logger.info(
            "[SCHEDULED_PIPELINE][INITIAL_DATE] date=%s",
            settings.start_date,
        )
    elif date_has_successful_run(settings.postgres_dsn, latest):
        candidates = [latest + timedelta(days=1)]
        logger.info(
            "[SCHEDULED_PIPELINE][LATEST_SUCCESS] date=%s next_date=%s",
            latest,
            candidates[0],
        )
    else:
        candidates = [latest, latest + timedelta(days=1)]
        logger.info(
            "[SCHEDULED_PIPELINE][LATEST_PENDING] date=%s next_date=%s",
            latest,
            candidates[1],
        )

    candidates = [day for day in candidates if day <= settings.schedule_end_date]
    if not candidates:
        logger.info(
            "[SCHEDULED_PIPELINE][SKIPPED] reason=archive_complete last_bronze_date=%s",
            latest,
        )
        return []

    results = []
    for day in candidates:
        status = process_day_flow(day.isoformat())
        results.append({"date": day.isoformat(), "status": status})
    logger.info("[SCHEDULED_PIPELINE][SUCCESS] dates=%s", len(results))
    return results
