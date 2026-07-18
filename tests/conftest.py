from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from replay_engine.app.core.config import Settings


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    value = Settings(
        raw_data_dir=tmp_path / "raw",
        normalized_data_dir=tmp_path / "normalized",
        manifest_dir=tmp_path / "manifests",
        quarantine_dir=tmp_path / "quarantine",
        queue_capacity=32,
        max_concurrent_replays=4,
    )
    value.create_directories()
    return value


@pytest.fixture
def csv_writer(settings: Settings) -> Callable[[str, list[str]], Path]:
    def write(name: str, rows: list[str]) -> Path:
        path = settings.raw_data_dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            "timestamp,open,high,low,close,volume,exchange\n" + "\n".join(rows) + "\n",
            encoding="utf-8",
        )
        return path

    return write
