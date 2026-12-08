import csv
import json
from datetime import date

import duckdb
import pytest
import requests

from ais_pipeline.ingestion.downloader import bronze_dir, download_day
from ais_pipeline.ingestion.reader import (
    EXPECTED_SCHEMA,
    SchemaDriftError,
    check_schema,
    inspect_bronze_day,
)
from conftest import SAMPLE_CSV, compress_csv

DAY = date(2025, 1, 1)


@pytest.fixture
def ingested(settings, lake):
    with requests.Session() as session:
        download_day(DAY, settings, lake, session)
    return lake


def test_profile_matches_sample(ingested):
    report = inspect_bronze_day(DAY, ingested, duckdb.connect())

    rows = list(csv.DictReader(SAMPLE_CSV.open()))
    assert report["row_count"] == len(rows)
    assert report["vessel_count"] == len({r["mmsi"] for r in rows})
    assert report["null_heading"] == sum(r["heading"] == "" for r in rows)
    assert report["null_imo"] == sum(r["imo"] == "" for r in rows)
    assert report["first_ts"] == "2025-01-01T00:00:00"

    saved = json.loads(ingested.read_text(ingested.path(*bronze_dir(DAY), "_profile.json")))
    assert saved == report


def test_status_with_decimals_is_accepted(ingested):
    # L'échantillon mélange "0" et "0.0" dans status : la lecture ne doit pas échouer
    report = inspect_bronze_day(DAY, ingested, duckdb.connect())
    assert report["null_status"] == sum(
        r["status"] == "" for r in csv.DictReader(SAMPLE_CSV.open())
    )


def test_schema_drift_is_detected(tmp_path):
    # Ancien format NOAA (colonnes en CamelCase) : le pipeline doit refuser le fichier
    old = tmp_path / "old.csv"
    old.write_text("MMSI,BaseDateTime,LAT,LON\n367733950,2024-01-01T00:00:00,48.4,-122.6\n")
    bad = compress_csv(old, tmp_path / "old.csv.zst")

    with pytest.raises(SchemaDriftError, match="mmsi"):
        check_schema(duckdb.connect(), bad.as_posix())


def test_schema_contract_has_17_columns():
    assert len(EXPECTED_SCHEMA) == 17
