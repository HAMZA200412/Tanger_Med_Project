"""Register Prefect deployments and keep the pipeline service serving them."""

from __future__ import annotations

import logging
import os

from prefect import serve
from prefect.schedules import Cron

from ais_pipeline.config import Settings
from ais_pipeline.flows.pipeline_flow import manual_pipeline, scheduled_pipeline

logging.getLogger("httpx").setLevel(logging.WARNING)

log = logging.getLogger(__name__)


def main() -> None:
    settings = Settings()
    manual_deployment = manual_pipeline.to_deployment(
        name="manuel",
        description=(
            "Traite les dates AIS indiquées dans AIS_START_DATE et AIS_END_DATE. "
            "Les journées déjà réussies dans pipeline_runs sont ignorées."
        ),
        parameters={
            "start_date": settings.start_date.isoformat(),
            "end_date": settings.end_date.isoformat(),
        },
        tags=["tanger-med", "ais", "manuel"],
    )
    scheduled_deployment = scheduled_pipeline.to_deployment(
        name="quotidien",
        description=(
            "Traite la dernière journée Bronze incomplète puis, si nécessaire, "
            "la journée NOAA suivante."
        ),
        schedule=Cron(
            os.getenv("AIS_PREFECT_CRON", "0 14 * * *"),
            timezone=os.getenv("AIS_PREFECT_TIMEZONE", "Africa/Casablanca"),
        ),
        tags=["tanger-med", "ais", "planifie"],
    )
    log.info(
        "[PREFECT][STARTED] manual_dates=%s..%s schedule=%s timezone=%s",
        settings.start_date,
        settings.end_date,
        os.getenv("AIS_PREFECT_CRON", "0 14 * * *"),
        os.getenv("AIS_PREFECT_TIMEZONE", "Africa/Casablanca"),
    )
    serve(manual_deployment, scheduled_deployment, limit=1)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
    )
    main()
