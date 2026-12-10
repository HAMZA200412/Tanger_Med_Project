"""Configuration centrale du pipeline.

Les valeurs viennent, par ordre de priorité :
  1. des variables d'environnement ;
  2. du fichier .env à la racine du projet ;
  3. des valeurs par défaut ci-dessous.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_prefix="AIS_", extra="ignore", populate_by_name=True
    )

    # --- Source NOAA ---
    base_url: str = "https://noaaocm.blob.core.windows.net/ais/csv2/csv2025"
    start_date: date = date(2025, 1, 1)
    end_date: date = date(2025, 1, 1)
    schedule_end_date: date = date(2025, 12, 31)
    http_timeout_s: int = 60

    # --- Data lake : "data/lake" (disque local) ou "s3://ais-lake" (SeaweedFS) ---
    lake_uri: str = "data/lake"
    work_dir: Path = Path("data/tmp")  # téléchargements en cours (.part)

    # --- Accès S3 (SeaweedFS) ---
    # Les identifiants sont partagés avec le conteneur SeaweedFS : ils gardent leur nom
    # d'origine (S3_ACCESS_KEY / S3_SECRET_KEY), sans le préfixe AIS_.
    s3_endpoint: str = "http://localhost:8333"
    s3_access_key: str = Field(default="admin", validation_alias="S3_ACCESS_KEY")
    s3_secret_key: str = Field(default="", validation_alias="S3_SECRET_KEY")
    postgres_dsn: str = "postgresql://ais:change-me@postgres:5432/ais"

    @model_validator(mode="after")
    def _check_dates(self) -> Settings:
        if self.end_date < self.start_date:
            raise ValueError(
                f"AIS_END_DATE ({self.end_date}) est avant AIS_START_DATE ({self.start_date})"
            )
        return self

    @property
    def lake_is_s3(self) -> bool:
        return self.lake_uri.startswith("s3://")
