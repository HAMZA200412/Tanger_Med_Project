"""Point d'entrée du pipeline en ligne de commande.

Exemples :
    python -m ais_pipeline.cli ingest
    python -m ais_pipeline.cli ingest --start 2025-01-01 --end 2025-01-03
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date

from ais_pipeline.analytics.kpis import calculate_and_store
from ais_pipeline.config import Settings
from ais_pipeline.ingestion.downloader import download_range
from ais_pipeline.ingestion.reader import inspect_bronze_day
from ais_pipeline.processing.cleaning import transform_day
from ais_pipeline.storage.duckdb_client import connect
from ais_pipeline.storage.lake import Lake

log = logging.getLogger("ais_pipeline")


def cmd_ingest(args: argparse.Namespace) -> int:
    overrides = {"start_date": args.start, "end_date": args.end}
    try:
        settings = Settings(**{k: v for k, v in overrides.items() if v is not None})
    except Exception:
        log.exception("[CONFIGURATION][FAILED]")
        raise
    log.info(
        "[PIPELINE][STARTED] period=%s..%s lake=%s",
        settings.start_date, settings.end_date, settings.lake_uri,
    )

    try:
        lake = Lake(settings)
        log.info(
            "[DATA_LAKE][SUCCESS] storage=%s uri=%s",
            "SeaweedFS/S3" if settings.lake_is_s3 else "local",
            settings.lake_uri,
        )
        con = connect(settings)
        log.info("[DUCKDB][SUCCESS] connection ready")
    except Exception:
        log.exception("[PIPELINE_INITIALIZATION][FAILED]")
        raise

    try:
        results = download_range(settings, lake)
    except Exception:
        log.exception(
            "[NOAA_DOWNLOAD][FAILED] period=%s..%s",
            settings.start_date,
            settings.end_date,
        )
        raise
    if not results:
        log.error("[PIPELINE][FAILED] aucun fichier ingéré sur la période demandée")
        return 1

    print(f"\n{'Jour':<12}{'Statut':<12}{'Taille':>10}{'Lignes':>14}{'Navires':>10}")
    for res in results:
        day = date.fromisoformat(res.day)
        try:
            report = inspect_bronze_day(day, lake, con)
        except Exception:
            log.exception("[BRONZE_VALIDATION][FAILED] date=%s", day)
            raise
        print(
            f"{res.day:<12}{res.status:<12}{res.size_bytes / 1e6:>8.1f}Mo"
            f"{report['row_count']:>14,}{report['vessel_count']:>10,}"
        )
        try:
            transform_day(con, lake, day, settings.work_dir)
        except Exception:
            log.exception("[BRONZE_TO_SILVER][FAILED] date=%s", day)
            raise
    try:
        kpis = calculate_and_store(con, lake, settings)
    except Exception:
        log.exception("[SILVER_TO_GOLD][FAILED]")
        raise
    points = [item["points"] for item in kpis["points_per_vessel"]]
    log.info(
        "[KPI_SUMMARY] quai_h=%.2f mouvement_h=%.2f validite=%d/%d (%.2f%%) "
        "navires=%d points_total=%d points_min=%d points_max=%d points_moyen_par_navire=%.1f",
        kpis["total_quay_hours"],
        kpis["total_moving_hours"],
        kpis["data_quality"]["valid_rows"],
        kpis["data_quality"]["rows_read"],
        kpis["valid_data_percentage"],
        len(points),
        sum(points),
        min(points, default=0),
        max(points, default=0),
        sum(points) / len(points) if points else 0.0,
    )
    for rank, vessel in enumerate(kpis["top_5_distance_km"], start=1):
        log.info(
            "[KPI_TOP_DISTANCE] rang=%d mmsi=%s distance_km=%.2f",
            rank,
            vessel["mmsi"],
            vessel["distance_km"],
        )
    log.info("[PIPELINE][SUCCESS] Gold est enregistré dans PostgreSQL et prêt pour l'API")
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    parser = argparse.ArgumentParser(prog="ais-pipeline", description="Pipeline AIS Tanger Med")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest = sub.add_parser("ingest", help="Télécharger NOAA -> Bronze + contrôle du schéma")
    ingest.add_argument("--start", type=date.fromisoformat, help="AAAA-MM-JJ (sinon .env)")
    ingest.add_argument("--end", type=date.fromisoformat, help="AAAA-MM-JJ (sinon .env)")
    ingest.set_defaults(func=cmd_ingest)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
