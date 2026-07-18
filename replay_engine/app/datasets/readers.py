from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from replay_engine.app.core.errors import DatasetNotReplayableError
from replay_engine.app.datasets.discovery import ensure_within
from replay_engine.app.models.dataset import DatasetManifest


class ParquetDatasetReader:
    def __init__(self, normalized_root: Path) -> None:
        self.normalized_root = normalized_root.resolve()

    def read(
        self,
        manifests: Iterable[DatasetManifest],
        *,
        instruments: set[str] | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for manifest in manifests:
            path = ensure_within(Path(manifest.normalized_file), self.normalized_root)
            if not path.is_file() or path.suffix.lower() != ".parquet":
                raise DatasetNotReplayableError("Normalized dataset file is unavailable")
            for row in pq.read_table(path).to_pylist():
                timestamp = row["timestamp"]
                if instruments is not None and row["instrument"] not in instruments:
                    continue
                if start_time is not None and timestamp < start_time:
                    continue
                if end_time is not None and timestamp > end_time:
                    continue
                rows.append(row)
        rows.sort(
            key=lambda row: (
                row["timestamp"],
                str(row["instrument"]).casefold(),
                str(row["dataset_id"]),
            )
        )
        return rows
