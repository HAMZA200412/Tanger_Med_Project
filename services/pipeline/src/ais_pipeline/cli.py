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

from ais_pipeline.config import Settings
from ais_pipeline.execution import run_manual_range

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
        settings.start_date,
        settings.end_date,
        settings.lake_uri,
    )
    try:
        results = run_manual_range(settings)
    except Exception:
        log.exception("[PIPELINE][FAILED] period=%s..%s", settings.start_date, settings.end_date)
        return 1
    log.info("[PIPELINE][SUCCESS] dates=%s Gold est à jour", len(results))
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
