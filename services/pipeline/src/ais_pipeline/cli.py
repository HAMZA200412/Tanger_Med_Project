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
    settings = Settings(**{k: v for k, v in overrides.items() if v is not None})
    log.info(
        "Ingestion du %s au %s vers %s", settings.start_date, settings.end_date, settings.lake_uri
    )

    lake = Lake(settings)
    con = connect(settings)
    results = download_range(settings, lake)
    if not results:
        log.error("Aucun fichier ingéré sur la période demandée")
        return 1

    print(f"\n{'Jour':<12}{'Statut':<12}{'Taille':>10}{'Lignes':>14}{'Navires':>10}")
    for res in results:
        report = inspect_bronze_day(date.fromisoformat(res.day), lake, con)
        print(
            f"{res.day:<12}{res.status:<12}{res.size_bytes / 1e6:>8.1f}Mo"
            f"{report['row_count']:>14,}{report['vessel_count']:>10,}"
        )
        transform_day(con, lake, date.fromisoformat(res.day), settings.work_dir)
    kpis = calculate_and_store(con, lake, settings)
    print("\nIndicateurs :")
    print(__import__("json").dumps(kpis, ensure_ascii=False, indent=2))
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
