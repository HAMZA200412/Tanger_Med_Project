"""Fixtures partagées.

Les tests ne touchent jamais Internet : un petit serveur HTTP local joue le rôle de NOAA
et sert un échantillon compressé construit à partir de tests/fixtures/ais_sample.csv.

L'échantillon contient volontairement quelques cas limites, réutilisés plus tard par les
tests de la couche Silver : deux points successifs pour 2 navires (calcul de distance),
une ligne en double, et une ligne invalide (MMSI trop court, latitude = 91).
"""

from __future__ import annotations

import functools
import threading
from datetime import date
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import duckdb
import pytest

from ais_pipeline.config import Settings
from ais_pipeline.storage.lake import Lake

FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE_CSV = FIXTURES / "ais_sample.csv"
DAY = date(2025, 1, 1)


def compress_csv(source: Path, target: Path) -> Path:
    """Compresse un CSV en zstd avec DuckDB, en gardant les valeurs telles quelles."""
    target.parent.mkdir(parents=True, exist_ok=True)
    duckdb.execute(
        f"COPY (SELECT * FROM read_csv('{source.as_posix()}', header=true, all_varchar=true)) "
        f"TO '{target.as_posix()}' (FORMAT csv, HEADER, COMPRESSION zstd)"
    )
    return target


class _QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *args) -> None:  # pas de logs HTTP dans la sortie des tests
        pass


@pytest.fixture
def noaa_dir(tmp_path: Path) -> Path:
    """Dossier servi par le faux serveur NOAA, avec le fichier du 1er janvier."""
    directory = tmp_path / "noaa"
    compress_csv(SAMPLE_CSV, directory / "ais-2025-01-01.csv.zst")
    return directory


@pytest.fixture
def noaa_server(noaa_dir: Path):
    handler = functools.partial(_QuietHandler, directory=str(noaa_dir))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


@pytest.fixture
def settings(tmp_path: Path, noaa_server: str) -> Settings:
    # _env_file=None : les tests n'utilisent jamais le .env du développeur
    return Settings(
        _env_file=None,
        base_url=noaa_server,
        lake_uri=str(tmp_path / "lake"),
        work_dir=tmp_path / "tmp",
        start_date=DAY,
        end_date=DAY,
    )


@pytest.fixture
def lake(settings: Settings) -> Lake:
    return Lake(settings)
