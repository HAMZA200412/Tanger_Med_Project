"""Ingestion (suite) : vérifier le fichier Bronze et produire un premier profil.

On NE nettoie PAS ici : c'est le rôle de la couche Silver.
On vérifie seulement que le fichier est lisible et conforme au contrat de schéma.
"""

from __future__ import annotations

import json
import logging
from datetime import date

import duckdb

from ais_pipeline.ingestion.downloader import bronze_dir, file_name
from ais_pipeline.storage.lake import Lake

log = logging.getLogger(__name__)

# Contrat de schéma : colonnes attendues, dans l'ordre, avec leur type de lecture.
# status et cargo sont lus en DOUBLE ("0" ou "0.0" selon les lignes) ; ils seront
# convertis en entiers dans la couche Silver.
EXPECTED_SCHEMA: dict[str, str] = {
    "mmsi": "BIGINT",
    "base_date_time": "TIMESTAMP",
    "longitude": "DOUBLE",
    "latitude": "DOUBLE",
    "sog": "DOUBLE",
    "cog": "DOUBLE",
    "heading": "DOUBLE",
    "vessel_name": "VARCHAR",
    "imo": "VARCHAR",
    "call_sign": "VARCHAR",
    "vessel_type": "INTEGER",
    "status": "DOUBLE",
    "length": "DOUBLE",
    "width": "DOUBLE",
    "draft": "DOUBLE",
    "cargo": "DOUBLE",
    "transceiver": "VARCHAR",
}


class SchemaDriftError(Exception):
    """Les colonnes du fichier ne correspondent plus au contrat."""


def _q(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def read_bronze_sql(uri: str) -> str:
    """Expression SQL qui lit les valeurs brutes sans échouer sur les lignes invalides.

    hive_partitioning=false : sinon DuckDB ajoute une colonne 'date' à cause du dossier date=...
    """
    return (
        f"read_csv({_q(uri)}, compression='zstd', header=true, all_varchar=true, "
        f"hive_partitioning=false, nullstr=['', 'NaN', 'nan'])"
    )


def check_schema(con: duckdb.DuckDBPyConnection, uri: str) -> None:
    """Lit uniquement l'en-tête et compare les colonnes au contrat."""
    cursor = con.execute(
        f"SELECT * FROM read_csv({_q(uri)}, compression='zstd', header=true, "
        f"all_varchar=true, hive_partitioning=false) LIMIT 0"
    )
    actual = [col[0] for col in cursor.description]
    expected = list(EXPECTED_SCHEMA)
    if actual != expected:
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        raise SchemaDriftError(
            f"Schéma inattendu. Colonnes manquantes : {missing} | inattendues : {extra}"
        )


def profile(con: duckdb.DuckDBPyConnection, uri: str) -> dict:
    """Premier état des lieux : volume, période couverte, valeurs manquantes par colonne."""
    null_counts = ", ".join(f"count(*) - count({c}) AS null_{c}" for c in EXPECTED_SCHEMA)
    cursor = con.execute(
        f"""
        SELECT count(*)             AS row_count,
               count(DISTINCT mmsi) AS vessel_count,
               min(try_cast(base_date_time AS TIMESTAMP)) AS first_ts,
               max(try_cast(base_date_time AS TIMESTAMP)) AS last_ts,
               {null_counts}
        FROM {read_bronze_sql(uri)}
        """
    )
    names = [col[0] for col in cursor.description]
    values = dict(zip(names, cursor.fetchone(), strict=True))
    return {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in values.items()}


def inspect_bronze_day(day: date, lake: Lake, con: duckdb.DuckDBPyConnection) -> dict:
    """Vérifie le schéma du fichier du jour, calcule son profil et l'écrit dans Bronze."""
    uri = lake.uri(*bronze_dir(day), file_name(day))
    log.info("[BRONZE_SCHEMA][STARTED] date=%s source=%s", day, uri)
    try:
        check_schema(con, uri)
    except Exception:
        log.exception("[BRONZE_SCHEMA][FAILED] date=%s source=%s", day, uri)
        raise
    log.info("[BRONZE_SCHEMA][SUCCESS] date=%s expected_columns=%s", day, len(EXPECTED_SCHEMA))

    log.info("[BRONZE_PROFILE][STARTED] date=%s source=%s", day, uri)
    try:
        report = {"day": day.isoformat(), **profile(con, uri)}
        lake.write_text(
            lake.path(*bronze_dir(day), "_profile.json"),
            json.dumps(report, indent=2),
        )
    except Exception:
        log.exception("[BRONZE_PROFILE][FAILED] date=%s", day)
        raise
    log.info(
        "[BRONZE_PROFILE][SUCCESS] date=%s path=%s rows=%s vessels=%s",
        day, lake.path(*bronze_dir(day), "_profile.json"),
        report["row_count"], report["vessel_count"],
    )
    log.info(
        "Profil %s : %s lignes, %s navires", day, f"{report['row_count']:,}", report["vessel_count"]
    )
    return report
