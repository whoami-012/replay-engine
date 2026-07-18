from __future__ import annotations

from dataclasses import dataclass
from datetime import time
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pandas as pd

from replay_engine.app.models.dataset import (
    DatasetCandidate,
    IssueSeverity,
    ValidationIssue,
    ValidationResult,
)


@dataclass(frozen=True, slots=True)
class ValidatedDataset:
    result: ValidationResult
    frame: pd.DataFrame


def _issue(code: str, severity: IssueSeverity, message: str, **context: object) -> ValidationIssue:
    return ValidationIssue(code=code, severity=severity, message=message, context=context)


def _expected_seconds(interval: str | None) -> int | None:
    if not interval:
        return None
    if interval.endswith("m") and interval[:-1].isdigit():
        return int(interval[:-1]) * 60
    if interval.endswith("d") and interval[:-1].isdigit():
        return int(interval[:-1]) * 86_400
    return None


def _decimal(value: object) -> Decimal | None:
    try:
        result = Decimal(str(value).strip())
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


class DatasetValidator:
    def validate(self, candidate: DatasetCandidate) -> ValidatedDataset:
        issues = list(candidate.discovery_issues)
        mapping = candidate.columns
        missing = [
            name
            for name in ("timestamp", "open", "high", "low", "close")
            if getattr(mapping, name) is None
        ]
        if missing:
            issues.append(
                _issue(
                    "missing_required_columns",
                    IssueSeverity.FATAL,
                    "Required CSV columns are missing or ambiguous",
                    columns=missing,
                )
            )
            empty = pd.DataFrame()
            return ValidatedDataset(
                ValidationResult(
                    candidate=candidate,
                    issues=issues,
                    row_count=0,
                    volume_available=False,
                    fatal=True,
                ),
                empty,
            )

        try:
            frame = pd.read_csv(candidate.source_file, dtype=str)
        except Exception as exc:
            issues.append(
                _issue(
                    "csv_unreadable",
                    IssueSeverity.FATAL,
                    "CSV could not be read",
                    error_type=type(exc).__name__,
                )
            )
            frame = pd.DataFrame()
            return ValidatedDataset(
                ValidationResult(
                    candidate=candidate,
                    issues=issues,
                    row_count=0,
                    volume_available=False,
                    fatal=True,
                ),
                frame,
            )

        timestamp_column = str(mapping.timestamp)
        parsed = pd.to_datetime(frame[timestamp_column], errors="coerce")
        invalid_timestamp_count = int(parsed.isna().sum())
        if invalid_timestamp_count:
            issues.append(
                _issue(
                    "invalid_timestamp",
                    IssueSeverity.FATAL,
                    "One or more timestamps are not parseable",
                    count=invalid_timestamp_count,
                )
            )
        try:
            zone = ZoneInfo(candidate.timezone)
        except ZoneInfoNotFoundError:
            issues.append(
                _issue("invalid_timezone", IssueSeverity.FATAL, "Configured timezone is unknown")
            )
            zone = ZoneInfo("UTC")
        if getattr(parsed.dt, "tz", None) is None:
            issues.append(
                _issue(
                    "timezone_ambiguous",
                    IssueSeverity.WARNING,
                    "Naive timestamps were interpreted using the configured dataset timezone",
                    timezone=candidate.timezone,
                )
            )
            try:
                parsed = parsed.dt.tz_localize(zone, ambiguous="raise", nonexistent="raise")
            except (ValueError, TypeError):
                issues.append(
                    _issue(
                        "timezone_localization_failed",
                        IssueSeverity.FATAL,
                        "Timestamps are ambiguous or nonexistent in the configured timezone",
                    )
                )
        else:
            parsed = parsed.dt.tz_convert(zone)
        frame["__timestamp"] = parsed

        valid_timestamps = parsed.dropna()
        if not valid_timestamps.is_monotonic_increasing:
            issues.append(
                _issue(
                    "not_chronological", IssueSeverity.ERROR, "Rows are not chronologically ordered"
                )
            )
        duplicate_count = int(valid_timestamps.duplicated().sum())
        if duplicate_count:
            issues.append(
                _issue(
                    "duplicate_timestamp",
                    IssueSeverity.ERROR,
                    "Duplicate timestamps were found",
                    count=duplicate_count,
                )
            )

        price_columns = [str(mapping.open), str(mapping.high), str(mapping.low), str(mapping.close)]
        decimals: dict[str, pd.Series] = {}
        for logical_name, source_name in zip(
            ("open", "high", "low", "close"), price_columns, strict=True
        ):
            series = frame[source_name].map(_decimal)
            decimals[logical_name] = series
            invalid_count = int(series.isna().sum())
            if invalid_count:
                issues.append(
                    _issue(
                        "null_or_non_numeric_price",
                        IssueSeverity.FATAL,
                        f"{logical_name} contains null or non-numeric values",
                        count=invalid_count,
                    )
                )
            negative_count = int(series.map(lambda value: value is not None and value < 0).sum())
            if negative_count:
                issues.append(
                    _issue(
                        "negative_price",
                        IssueSeverity.FATAL,
                        f"{logical_name} contains negative values",
                        count=negative_count,
                    )
                )
            frame[f"__{logical_name}"] = series

        invalid_ohlc = 0
        flat_candles = 0
        for open_, high, low, close in zip(
            decimals["open"], decimals["high"], decimals["low"], decimals["close"], strict=True
        ):
            if None in (open_, high, low, close):
                continue
            if not (low <= open_ <= high and low <= close <= high and low <= high):
                invalid_ohlc += 1
            if open_ == high == low == close:
                flat_candles += 1
        if invalid_ohlc:
            issues.append(
                _issue(
                    "invalid_ohlc",
                    IssueSeverity.FATAL,
                    "OHLC relationships are invalid",
                    count=invalid_ohlc,
                )
            )
        if flat_candles:
            issues.append(
                _issue(
                    "flat_candles",
                    IssueSeverity.INFO,
                    "Flat candles were found",
                    count=flat_candles,
                )
            )

        volume_available = False
        if mapping.volume:
            volume = frame[mapping.volume].map(_decimal)
            frame["__volume"] = volume
            negative_volume = int(volume.map(lambda value: value is not None and value < 0).sum())
            if negative_volume:
                issues.append(
                    _issue(
                        "negative_volume",
                        IssueSeverity.FATAL,
                        "Volume contains negative values",
                        count=negative_volume,
                    )
                )
            non_null = volume.dropna()
            volume_available = bool(not non_null.empty and (non_null != 0).any())
            if not volume_available:
                issues.append(
                    _issue(
                        "zero_volume_dataset",
                        IssueSeverity.WARNING,
                        "Volume is entirely zero or unavailable and will normalize to null",
                    )
                )
        else:
            frame["__volume"] = None
            issues.append(
                _issue("volume_missing", IssueSeverity.INFO, "Dataset has no volume column")
            )

        if mapping.open_interest:
            frame["__open_interest"] = frame[mapping.open_interest].map(_decimal)
        else:
            frame["__open_interest"] = None

        expected = _expected_seconds(candidate.interval)
        if expected and len(valid_timestamps) > 1:
            sorted_times = valid_timestamps.sort_values()
            same_session = sorted_times.groupby(sorted_times.dt.date)
            diffs = same_session.diff().dropna().dt.total_seconds()
            missing_count = int((diffs > expected).sum())
            irregular_count = int(((diffs != expected) & (diffs > 0)).sum())
            if missing_count:
                issues.append(
                    _issue(
                        "missing_intervals",
                        IssueSeverity.WARNING,
                        "Expected candle intervals are missing",
                        count=missing_count,
                    )
                )
            if irregular_count:
                issues.append(
                    _issue(
                        "irregular_intervals",
                        IssueSeverity.WARNING,
                        "Irregular intraday timestamp spacing was found",
                        count=irregular_count,
                    )
                )

        if not valid_timestamps.empty:
            weekend_count = int((valid_timestamps.dt.dayofweek >= 5).sum())
            if weekend_count:
                issues.append(
                    _issue(
                        "weekend_rows",
                        IssueSeverity.WARNING,
                        "Rows occur on a weekend",
                        count=weekend_count,
                    )
                )
            if candidate.interval and candidate.interval.endswith("m"):
                incomplete = 0
                for _, group in valid_timestamps.groupby(valid_timestamps.dt.date):
                    local_times = group.dt.time
                    if local_times.min() > time(9, 15) or local_times.max() < time(15, 30):
                        incomplete += 1
                if incomplete:
                    issues.append(
                        _issue(
                            "incomplete_sessions",
                            IssueSeverity.WARNING,
                            "One or more trading sessions appear incomplete",
                            count=incomplete,
                        )
                    )

        blocking = any(
            issue.severity in {IssueSeverity.ERROR, IssueSeverity.FATAL} for issue in issues
        )
        return ValidatedDataset(
            ValidationResult(
                candidate=candidate,
                issues=issues,
                row_count=len(frame),
                volume_available=volume_available,
                fatal=blocking,
            ),
            frame,
        )
