from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
from datetime import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from replay_engine.app.core.errors import DatasetNotReplayableError
from replay_engine.app.core.logging import log_context
from replay_engine.app.datasets.validation import DatasetValidator, ValidatedDataset
from replay_engine.app.models.dataset import DatasetCandidate, DatasetManifest


def file_hash(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(value, handle, indent=2, sort_keys=True, default=str)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, path)
    except BaseException:
        Path(temporary_name).unlink(missing_ok=True)
        raise


class DatasetNormalizer:
    def __init__(
        self,
        normalized_dir: Path,
        manifest_dir: Path,
        quarantine_dir: Path,
        validator: DatasetValidator | None = None,
    ) -> None:
        self.normalized_dir = normalized_dir.resolve()
        self.manifest_dir = manifest_dir.resolve()
        self.quarantine_dir = quarantine_dir.resolve()
        self.validator = validator or DatasetValidator()
        self._logger = logging.getLogger(__name__)

    def normalize(self, candidate: DatasetCandidate) -> DatasetManifest:
        validated = self.validator.validate(candidate)
        content_hash = file_hash(candidate.source_file)
        severity_counts: dict[str, int] = {}
        for issue in validated.result.issues:
            severity = str(issue.severity)
            severity_counts[severity] = severity_counts.get(severity, 0) + 1
        if validated.result.fatal:
            report = {
                "source_file": str(candidate.source_file),
                "content_hash": content_hash,
                "issues": [issue.model_dump(mode="json") for issue in validated.result.issues],
            }
            _atomic_json(self.quarantine_dir / f"{content_hash[:24]}.json", report)
            log_context(
                self._logger,
                logging.WARNING,
                "dataset normalization blocked",
                instrument=candidate.instrument,
                interval=candidate.interval,
                validation_issue_counts=severity_counts,
                content_hash=content_hash,
            )
            raise DatasetNotReplayableError(
                "Dataset has blocking validation issues",
                details={"issues": report["issues"]},
            )
        if not candidate.instrument or not candidate.interval:
            raise DatasetNotReplayableError("Dataset metadata requires explicit configuration")

        identity = {
            "instrument": candidate.instrument,
            "exchange": candidate.exchange,
            "interval": candidate.interval,
            "timezone": candidate.timezone,
            "content_hash": content_hash,
        }
        dataset_id = hashlib.sha256(
            json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()[:24]
        rows = self._canonical_rows(validated, candidate, dataset_id)
        if not rows:
            raise DatasetNotReplayableError("Dataset contains no replayable rows")

        normalized_file = self.normalized_dir / f"{dataset_id}.parquet"
        normalized_file.parent.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(rows)
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{dataset_id}.", suffix=".parquet", dir=self.normalized_dir
        )
        os.close(descriptor)
        try:
            pq.write_table(
                table,
                temporary_name,
                compression="zstd",
                use_dictionary=["instrument", "exchange", "interval", "dataset_id"],
                write_statistics=True,
            )
            os.replace(temporary_name, normalized_file)
        except BaseException:
            Path(temporary_name).unlink(missing_ok=True)
            raise

        session_dates = {row["session_date"] for row in rows}
        complete_dates = {row["session_date"] for row in rows if row["is_session_complete"] is True}
        manifest = DatasetManifest(
            dataset_id=dataset_id,
            instrument=candidate.instrument,
            exchange=candidate.exchange,
            interval=candidate.interval,
            source_file=str(candidate.source_file),
            normalized_file=str(normalized_file),
            timezone=candidate.timezone,
            start_time=rows[0]["timestamp"],
            end_time=rows[-1]["timestamp"],
            row_count=len(rows),
            session_count=len(session_dates),
            complete_session_count=len(complete_dates),
            volume_available=validated.result.volume_available,
            volume_interpretation=(
                "reported" if validated.result.volume_available else "unavailable"
            ),
            quality_status=("usable_with_warnings" if validated.result.issues else "usable"),
            issues=validated.result.issues,
            content_hash=content_hash,
        )
        _atomic_json(self.manifest_dir / f"{dataset_id}.json", manifest.model_dump(mode="json"))
        log_context(
            self._logger,
            logging.INFO,
            "dataset normalized",
            dataset_id=dataset_id,
            instrument=candidate.instrument,
            interval=candidate.interval,
            row_count=len(rows),
            validation_issue_counts=severity_counts,
        )
        return manifest

    @staticmethod
    def _canonical_rows(
        validated: ValidatedDataset, candidate: DatasetCandidate, dataset_id: str
    ) -> list[dict[str, Any]]:
        frame = validated.frame.sort_values("__timestamp", kind="mergesort")
        session_completeness: dict[object, bool | None] = {}
        session_last_timestamp: dict[object, object] = {}
        if candidate.interval and candidate.interval.endswith("m"):
            for session_date, group in frame.groupby(frame["__timestamp"].dt.date):
                values = group["__timestamp"].dt.time
                session_completeness[session_date] = bool(
                    values.min() <= time(9, 15) and values.max() >= time(15, 30)
                )
                session_last_timestamp[session_date] = group["__timestamp"].max()
        rows: list[dict[str, Any]] = []
        for record in frame.to_dict(orient="records"):
            timestamp = record["__timestamp"].to_pydatetime()
            session_date = timestamp.date()
            volume = record["__volume"] if validated.result.volume_available else None
            rows.append(
                {
                    "instrument": candidate.instrument,
                    "exchange": candidate.exchange,
                    "interval": candidate.interval,
                    "timestamp": timestamp,
                    "open": Decimal(record["__open"]),
                    "high": Decimal(record["__high"]),
                    "low": Decimal(record["__low"]),
                    "close": Decimal(record["__close"]),
                    "volume": Decimal(volume) if volume is not None else None,
                    "open_interest": (
                        Decimal(record["__open_interest"])
                        if record["__open_interest"] is not None
                        else None
                    ),
                    "source_file": str(candidate.source_file),
                    "dataset_id": dataset_id,
                    "session_date": session_date,
                    "is_session_complete": (
                        session_completeness.get(session_date)
                        if record["__timestamp"] == session_last_timestamp.get(session_date)
                        else None
                    ),
                }
            )
        return rows
