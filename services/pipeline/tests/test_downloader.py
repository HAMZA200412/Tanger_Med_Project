import hashlib
import json
from datetime import date

import requests

from ais_pipeline.ingestion.downloader import (
    bronze_dir,
    build_url,
    download_day,
    download_range,
    file_name,
)

DAY = date(2025, 1, 1)


def test_build_url():
    assert (
        build_url("https://x.net/csv2025/", DAY) == "https://x.net/csv2025/ais-2025-01-01.csv.zst"
    )


def test_download_stores_file_in_bronze_with_manifest(settings, lake, noaa_dir):
    with requests.Session() as session:
        result = download_day(DAY, settings, lake, session)

    stored = lake.path(*bronze_dir(DAY), file_name(DAY))
    original = (noaa_dir / file_name(DAY)).read_bytes()
    assert result.status == "downloaded"
    assert lake.size(stored) == len(original)
    assert result.sha256 == hashlib.sha256(original).hexdigest()

    manifest = json.loads(lake.read_text(lake.path(*bronze_dir(DAY), "_manifest.json")))
    assert manifest["sha256"] == result.sha256
    assert not list(settings.work_dir.glob("*.part")), "aucun fichier temporaire ne doit rester"


def test_second_run_is_skipped(settings, lake):
    with requests.Session() as session:
        first = download_day(DAY, settings, lake, session)
        second = download_day(DAY, settings, lake, session)

    assert second.status == "skipped"
    assert second.sha256 == first.sha256


def test_missing_day_is_ignored(settings, lake):
    # Le 2 janvier n'existe pas sur le faux serveur : le pipeline continue sans planter
    settings.end_date = date(2025, 1, 2)
    results = download_range(settings, lake)
    assert [r.day for r in results] == ["2025-01-01"]
