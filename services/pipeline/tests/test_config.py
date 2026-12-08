from datetime import date

import pytest
from pydantic import ValidationError

from ais_pipeline.config import Settings


def test_reads_ais_prefixed_and_s3_variables(monkeypatch):
    monkeypatch.setenv("AIS_START_DATE", "2025-01-02")
    monkeypatch.setenv("AIS_END_DATE", "2025-01-03")
    monkeypatch.setenv("AIS_LAKE_URI", "s3://ais-lake")
    monkeypatch.setenv("S3_ACCESS_KEY", "admin")
    monkeypatch.setenv("S3_SECRET_KEY", "secret123")

    s = Settings(_env_file=None)

    assert s.start_date == date(2025, 1, 2)
    assert s.end_date == date(2025, 1, 3)
    assert s.lake_is_s3
    assert s.s3_secret_key == "secret123"


def test_end_before_start_is_rejected():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, start_date=date(2025, 1, 5), end_date=date(2025, 1, 1))
