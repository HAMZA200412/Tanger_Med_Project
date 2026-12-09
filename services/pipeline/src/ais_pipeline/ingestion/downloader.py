"""Ingestion : télécharger les fichiers AIS quotidiens de NOAA dans la couche Bronze.

Règles :
  1. Streaming par morceaux : le fichier ne passe jamais entièrement en mémoire.
  2. Écriture dans un fichier .part temporaire, rangé dans le lake seulement s'il est complet.
  3. Retries automatiques sur les erreurs réseau et serveur (pas sur un 404).
  4. Idempotence : un fichier déjà présent et complet n'est pas retéléchargé.
  5. Un manifest JSON trace chaque téléchargement (URL, taille, SHA-256, date).
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from ais_pipeline.config import Settings
from ais_pipeline.storage.lake import Lake

log = logging.getLogger(__name__)
CHUNK_SIZE = 50 * 1024 * 1024  # 50 Mo


class RemoteFileNotFound(Exception):
    """Le fichier n'existe pas sur le serveur (date absente) : inutile de réessayer."""


class TransientDownloadError(IOError):
    """Erreur passagère (coupure, téléchargement incomplet, erreur 5xx) : on réessaie."""


@dataclass
class DownloadResult:
    day: str
    source_url: str
    lake_path: str
    size_bytes: int
    sha256: str
    downloaded_at: str
    status: str  # "downloaded" ou "skipped"


# --- Noms et chemins ------------------------------------------------------------


def file_name(day: date) -> str:
    return f"ais-{day:%Y-%m-%d}.csv.zst"


def build_url(base_url: str, day: date) -> str:
    return f"{base_url.rstrip('/')}/{file_name(day)}"


def bronze_dir(day: date) -> tuple[str, str]:
    # Partition par date : bronze/date=2025-01-01/
    return ("bronze", f"date={day:%Y-%m-%d}")


# --- HTTP -------------------------------------------------------------------------

# Réessaie sur les erreurs passagères (coupure, timeout, 5xx, fichier incomplet),
# jamais sur un 404 : 2 s, 4 s, 8 s... (max 60 s), 5 tentatives au total.
_retry_on_transient_errors = retry(
    retry=retry_if_exception_type(
        (requests.ConnectionError, requests.Timeout, TransientDownloadError)
    ),
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=2, max=60),
    reraise=True,
)


@_retry_on_transient_errors
def remote_size(session: requests.Session, url: str, timeout: int) -> int | None:
    """Taille annoncée par le serveur, sans télécharger le fichier."""
    r = session.head(url, timeout=timeout)
    if r.status_code == 404:
        raise RemoteFileNotFound(url)
    if r.status_code >= 500:
        raise TransientDownloadError(f"Erreur serveur {r.status_code} sur {url}")
    r.raise_for_status()
    size = r.headers.get("Content-Length")
    return int(size) if size else None


@_retry_on_transient_errors
def _stream_to_file(session: requests.Session, url: str, target, timeout: int) -> tuple[int, str]:
    """Télécharge en streaming et calcule le SHA-256 au passage. Retourne (taille, sha256)."""
    sha = hashlib.sha256()
    written = 0
    with session.get(url, stream=True, timeout=timeout) as r:
        if r.status_code == 404:
            raise RemoteFileNotFound(url)
        if r.status_code >= 500:
            raise TransientDownloadError(f"Erreur serveur {r.status_code} sur {url}")
        r.raise_for_status()
        expected = int(r.headers.get("Content-Length", 0)) or None
        with open(target, "wb") as f:
            for chunk in r.iter_content(CHUNK_SIZE):
                f.write(chunk)
                sha.update(chunk)
                written += len(chunk)
    if expected is not None and written != expected:
        raise TransientDownloadError(f"Téléchargement incomplet : {written}/{expected} octets")
    return written, sha.hexdigest()


# --- Ingestion d'un jour / d'une période ----------------------------------------------


def download_day(
    day: date, settings: Settings, lake: Lake, session: requests.Session
) -> DownloadResult:
    url = build_url(settings.base_url, day)
    data_path = lake.path(*bronze_dir(day), file_name(day))
    manifest_path = lake.path(*bronze_dir(day), "_manifest.json")

    log.info("[NOAA_DOWNLOAD][STARTED] date=%s url=%s", day, url)
    try:
        expected = remote_size(session, url, settings.http_timeout_s)
    except RemoteFileNotFound:
        log.warning("[NOAA_DOWNLOAD][SKIPPED] date=%s reason=file_not_published", day)
        raise
    except Exception:
        log.exception("[NOAA_DOWNLOAD][FAILED] date=%s phase=metadata url=%s", day, url)
        raise

    # Idempotence : déjà présent et complet -> on ne retélécharge pas
    if lake.exists(data_path) and lake.exists(manifest_path):
        if expected is None or lake.size(data_path) == expected:
            log.info(
                "[BRONZE_STORAGE][SKIPPED] date=%s reason=already_present path=%s",
                day, data_path,
            )
            previous = json.loads(lake.read_text(manifest_path))
            log.info(
                "[MANIFEST][SUCCESS] date=%s path=%s status=already_present",
                day,
                manifest_path,
            )
            return DownloadResult(**{**previous, "status": "skipped"})

    settings.work_dir.mkdir(parents=True, exist_ok=True)
    tmp = settings.work_dir / f"{file_name(day)}.part"
    log.info("[NOAA_DOWNLOAD][PROGRESS] date=%s transfer=streaming", day)
    try:
        try:
            size, sha256 = _stream_to_file(session, url, tmp, settings.http_timeout_s)
            log.info(
                "[NOAA_DOWNLOAD][SUCCESS] date=%s size_bytes=%s sha256=%s",
                day, size, sha256,
            )
        except RemoteFileNotFound:
            log.warning("[NOAA_DOWNLOAD][SKIPPED] date=%s reason=file_not_published", day)
            raise
        except Exception:
            log.exception("[NOAA_DOWNLOAD][FAILED] date=%s phase=transfer url=%s", day, url)
            raise
        try:
            lake.upload(tmp, data_path)
            log.info(
                "[BRONZE_STORAGE][SUCCESS] date=%s storage=%s path=%s size_bytes=%s",
                day, "SeaweedFS/S3" if settings.lake_is_s3 else "local", data_path, size,
            )
        except Exception:
            log.exception(
                "[BRONZE_STORAGE][FAILED] date=%s storage=%s path=%s",
                day, "SeaweedFS/S3" if settings.lake_is_s3 else "local", data_path,
            )
            raise
    finally:
        tmp.unlink(missing_ok=True)

    result = DownloadResult(
        day=day.isoformat(),
        source_url=url,
        lake_path=lake.uri(*bronze_dir(day), file_name(day)),
        size_bytes=size,
        sha256=sha256,
        downloaded_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        status="downloaded",
    )
    try:
        log.info("[MANIFEST][STARTED] date=%s path=%s", day, manifest_path)
        lake.write_text(manifest_path, json.dumps(asdict(result), indent=2))
        log.info("[MANIFEST][SUCCESS] date=%s path=%s", day, manifest_path)
    except Exception:
        log.exception("[MANIFEST][FAILED] date=%s path=%s", day, manifest_path)
        raise
    log.info(
        "[BRONZE_STORAGE][SUCCESS] date=%s path=%s size_mo=%.1f",
        day,
        result.lake_path,
        size / 1e6,
    )
    return result


def download_range(settings: Settings, lake: Lake) -> list[DownloadResult]:
    results: list[DownloadResult] = []
    log.info(
        "[NOAA_DOWNLOAD][STARTED] range_start=%s range_end=%s",
        settings.start_date, settings.end_date,
    )
    day = settings.start_date
    with requests.Session() as session:
        while day <= settings.end_date:
            try:
                results.append(download_day(day, settings, lake, session))
            except RemoteFileNotFound:
                log.warning("[NOAA_DOWNLOAD][SKIPPED] date=%s reason=file_not_published", day)
            except Exception:
                log.exception("[NOAA_DOWNLOAD][FAILED] date=%s", day)
                raise
            day += timedelta(days=1)
    if results:
        log.info(
            "[NOAA_DOWNLOAD][SUCCESS] files_available=%s downloaded=%s skipped=%s",
            len(results),
            sum(result.status == "downloaded" for result in results),
            sum(result.status == "skipped" for result in results),
        )
    else:
        log.warning("[NOAA_DOWNLOAD][SKIPPED] reason=no_files_available_for_range")
    return results
