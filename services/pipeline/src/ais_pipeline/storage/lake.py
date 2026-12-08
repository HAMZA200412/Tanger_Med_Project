"""Accès au data lake, sur le disque local OU dans SeaweedFS (S3).

Le reste du code passe toujours par cette classe : il ne sait pas (et n'a pas besoin
de savoir) où les fichiers sont réellement stockés. Changer de stockage = changer
AIS_LAKE_URI, sans toucher au code.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import fsspec

from ais_pipeline.config import Settings


class Lake:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        if settings.lake_is_s3:
            import s3fs

            self.fs = s3fs.S3FileSystem(
                key=settings.s3_access_key,
                secret=settings.s3_secret_key,
                client_kwargs={"endpoint_url": settings.s3_endpoint},
            )
            self._root = settings.lake_uri.removeprefix("s3://").rstrip("/")
            self._scheme = "s3://"
            if not self.fs.exists(self._root):
                self.fs.mkdir(self._root)
        else:
            self.fs = fsspec.filesystem("file")
            self._root = Path(settings.lake_uri).resolve().as_posix()
            self._scheme = ""

    # --- Chemins ---------------------------------------------------------------

    def path(self, *parts: str) -> str:
        """Chemin utilisé par fsspec (ex : 'ais-lake/bronze/date=2025-01-01/x.csv.zst')."""
        return "/".join([self._root, *parts])

    def uri(self, *parts: str) -> str:
        """Chemin complet utilisé par DuckDB (ex : 's3://ais-lake/bronze/...')."""
        return self._scheme + self.path(*parts)

    # --- Opérations ------------------------------------------------------------

    def exists(self, path: str) -> bool:
        return self.fs.exists(path)

    def size(self, path: str) -> int:
        return self.fs.size(path)

    def upload(self, local_file: Path, path: str) -> None:
        """Range un fichier local dans le lake (le fichier local est retiré ensuite)."""
        if self.settings.lake_is_s3:
            self.fs.put_file(str(local_file), path)
            local_file.unlink()
        else:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(local_file), path)  # simple renommage sur le même disque

    def write_text(self, path: str, text: str) -> None:
        if not self.settings.lake_is_s3:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.fs.pipe_file(path, text.encode("utf-8"))

    def read_text(self, path: str) -> str:
        return self.fs.cat_file(path).decode("utf-8")
