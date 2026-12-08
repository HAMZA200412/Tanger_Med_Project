"""Création d'une connexion DuckDB capable de lire le data lake (local ou S3)."""

from __future__ import annotations

from urllib.parse import urlparse

import duckdb

from ais_pipeline.config import Settings


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()  # base en mémoire : DuckDB calcule, il ne stocke rien
    if settings.lake_is_s3:
        # Dans Docker, l'extension est installée au build de l'image (pas d'internet requis).
        con.install_extension("httpfs")
        con.load_extension("httpfs")
        endpoint = urlparse(settings.s3_endpoint)
        con.execute(
            f"""
            CREATE OR REPLACE SECRET lake (
                TYPE s3,
                KEY_ID {_quote(settings.s3_access_key)},
                SECRET {_quote(settings.s3_secret_key)},
                ENDPOINT {_quote(endpoint.netloc)},
                URL_STYLE 'path',
                USE_SSL {"true" if endpoint.scheme == "https" else "false"},
                REGION 'us-east-1'
            )
            """
        )
    return con
