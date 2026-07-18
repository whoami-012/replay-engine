from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from replay_engine.app.core.config import Settings
from replay_engine.app.core.errors import DatasetNotReplayableError, PathSecurityError
from replay_engine.app.datasets.discovery import DatasetDiscovery
from replay_engine.app.datasets.normalization import DatasetNormalizer, file_hash
from replay_engine.app.datasets.schema_detection import detect_schema
from replay_engine.app.datasets.validation import DatasetValidator


def _codes(result: object) -> set[str]:
    return {issue.code for issue in result.issues}  # type: ignore[attr-defined]


def test_valid_csv_is_discovered_and_normalized_deterministically(
    settings: Settings, csv_writer: object
) -> None:
    path = csv_writer(  # type: ignore[operator]
        "NIFTY 50_5minute.csv",
        [
            "2025-06-02 09:15:00,100,102,99,101,10,NSE",
            "2025-06-02 09:20:00,101,103,100,102,12,NSE",
        ],
    )
    candidate = detect_schema(path, "Asia/Kolkata")
    validated = DatasetValidator().validate(candidate)
    assert not validated.result.fatal
    assert candidate.instrument == "NIFTY 50"
    assert candidate.interval == "5m"

    normalizer = DatasetNormalizer(
        settings.normalized_data_dir, settings.manifest_dir, settings.quarantine_dir
    )
    first = normalizer.normalize(candidate)
    second = normalizer.normalize(candidate)
    assert first.dataset_id == second.dataset_id
    assert first.content_hash == second.content_hash == file_hash(path)
    assert Path(first.normalized_file).is_file()
    assert first.start_time.tzinfo is not None


@pytest.mark.parametrize(
    ("name", "contents", "expected"),
    [
        (
            "missing_close_5minute.csv",
            "timestamp,open,high,low\n2025-01-01 09:15:00,1,2,0\n",
            "missing_required_columns",
        ),
        (
            "bad_time_5minute.csv",
            "timestamp,open,high,low,close\nnot-a-time,1,2,0,1\n",
            "invalid_timestamp",
        ),
        (
            "duplicate_5minute.csv",
            "timestamp,open,high,low,close\n2025-01-01 09:15:00,1,2,0,1\n"
            "2025-01-01 09:15:00,1,2,0,1\n",
            "duplicate_timestamp",
        ),
        (
            "bad_ohlc_5minute.csv",
            "timestamp,open,high,low,close\n2025-01-01 09:15:00,3,2,0,1\n",
            "invalid_ohlc",
        ),
    ],
)
def test_blocking_validation_issues(
    settings: Settings, name: str, contents: str, expected: str
) -> None:
    path = settings.raw_data_dir / name
    path.write_text(contents, encoding="utf-8")
    validated = DatasetValidator().validate(detect_schema(path, "Asia/Kolkata"))
    assert expected in _codes(validated.result)
    assert validated.result.fatal


def test_all_zero_volume_becomes_unavailable(settings: Settings, csv_writer: object) -> None:
    path = csv_writer(  # type: ignore[operator]
        "ZERO_5minute.csv",
        [
            "2025-06-02 09:15:00,1,2,0,1,0,NSE",
            "2025-06-02 09:20:00,1,2,0,1,0,NSE",
        ],
    )
    candidate = detect_schema(path, "Asia/Kolkata")
    result = DatasetValidator().validate(candidate).result
    assert "zero_volume_dataset" in _codes(result)
    manifest = DatasetNormalizer(
        settings.normalized_data_dir, settings.manifest_dir, settings.quarantine_dir
    ).normalize(candidate)
    assert not manifest.volume_available
    assert manifest.volume_interpretation == "unavailable"
    table = pq.read_table(manifest.normalized_file)
    assert table.column("volume").to_pylist() == [None, None]
    assert table.column("is_session_complete").to_pylist() == [None, False]


def test_irregular_interval_and_incomplete_session(settings: Settings, csv_writer: object) -> None:
    path = csv_writer(  # type: ignore[operator]
        "GAP_5minute.csv",
        [
            "2025-06-02 09:20:00,1,2,0,1,1,NSE",
            "2025-06-02 09:32:00,1,2,0,1,1,NSE",
        ],
    )
    result = DatasetValidator().validate(detect_schema(path, "Asia/Kolkata")).result
    assert {"irregular_intervals", "incomplete_sessions"} <= _codes(result)


def test_naive_timestamp_is_reported_as_ambiguous(settings: Settings, csv_writer: object) -> None:
    path = csv_writer(  # type: ignore[operator]
        "NAIVE_day.csv", ["2025-06-02,1,2,0,1,1,NSE"]
    )
    result = DatasetValidator().validate(detect_schema(path, "Asia/Kolkata")).result
    assert "timezone_ambiguous" in _codes(result)


def test_path_traversal_is_rejected(settings: Settings, tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    scanner = DatasetDiscovery(settings.raw_data_dir, "Asia/Kolkata")
    with pytest.raises(PathSecurityError):
        scanner.scan(outside)


def test_invalid_dataset_is_quarantined_without_modifying_raw(settings: Settings) -> None:
    path = settings.raw_data_dir / "BROKEN_5minute.csv"
    original = b"timestamp,open,high,low,close\nbad,1,2,0,1\n"
    path.write_bytes(original)
    normalizer = DatasetNormalizer(
        settings.normalized_data_dir, settings.manifest_dir, settings.quarantine_dir
    )
    with pytest.raises(DatasetNotReplayableError):
        normalizer.normalize(detect_schema(path, "Asia/Kolkata"))
    assert path.read_bytes() == original
    assert len(list(settings.quarantine_dir.glob("*.json"))) == 1
