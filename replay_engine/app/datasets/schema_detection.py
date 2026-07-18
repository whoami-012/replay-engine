from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from replay_engine.app.models.dataset import (
    ColumnMapping,
    DatasetCandidate,
    IssueSeverity,
    ValidationIssue,
)

_ALIASES: dict[str, tuple[str, ...]] = {
    "timestamp": ("timestamp", "datetime", "date", "time", "candle_time", "ts"),
    "open": ("open", "o", "open_price"),
    "high": ("high", "h", "high_price"),
    "low": ("low", "l", "low_price"),
    "close": ("close", "c", "close_price", "ltp"),
    "volume": ("volume", "vol", "v", "traded_volume"),
    "open_interest": ("open_interest", "openinterest", "oi"),
    "instrument": ("instrument", "symbol", "ticker", "tradingsymbol"),
    "exchange": ("exchange", "segment"),
}
_INTERVAL_PATTERN = re.compile(
    r"_(?P<value>\d+)?(?P<unit>minute|minutes|min|m|hour|hours|day|daily|d)$", re.IGNORECASE
)


def _normalized(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")


def _match_columns(columns: list[str]) -> tuple[ColumnMapping, list[ValidationIssue]]:
    normalized = {_normalized(column): column for column in columns}
    values: dict[str, str | None] = {}
    issues: list[ValidationIssue] = []
    for field, aliases in _ALIASES.items():
        matches = [normalized[alias] for alias in aliases if alias in normalized]
        if len(matches) > 1:
            issues.append(
                ValidationIssue(
                    code="ambiguous_column",
                    severity=IssueSeverity.ERROR,
                    message=f"Multiple columns match {field}",
                    context={"matches": matches},
                )
            )
            values[field] = None
        else:
            values[field] = matches[0] if matches else None
    return ColumnMapping.model_validate(values), issues


def infer_filename_metadata(path: Path) -> tuple[str | None, str | None]:
    stem = path.stem.strip()
    match = _INTERVAL_PATTERN.search(stem)
    if match is None:
        return stem or None, None
    value = int(match.group("value") or 1)
    unit = match.group("unit").lower()
    if unit in {"day", "daily", "d"}:
        interval = f"{value}d"
    elif unit in {"hour", "hours"}:
        interval = f"{value * 60}m"
    else:
        interval = f"{value}m"
    instrument = stem[: match.start()].strip(" _-")
    return instrument or None, interval


def infer_interval(timestamps: pd.Series) -> str | None:
    parsed = pd.to_datetime(timestamps, errors="coerce")
    parsed = parsed.dropna().sort_values().drop_duplicates()
    if len(parsed) < 2:
        return None
    diffs = parsed.diff().dropna().dt.total_seconds()
    # Overnight gaps are excluded when intraday spacing is present.
    short = diffs[diffs <= 8 * 60 * 60]
    seconds = float((short if not short.empty else diffs).median())
    if seconds > 0 and seconds % 86_400 == 0:
        return f"{int(seconds / 86_400)}d"
    if seconds > 0 and seconds % 60 == 0:
        return f"{int(seconds / 60)}m"
    return None


def detect_schema(path: Path, timezone: str) -> DatasetCandidate:
    issues: list[ValidationIssue] = []
    try:
        sample = pd.read_csv(path, nrows=10_000, dtype=str)
    except Exception as exc:
        return DatasetCandidate(
            source_file=path,
            timezone=timezone,
            requires_configuration=True,
            discovery_issues=[
                ValidationIssue(
                    code="csv_unreadable",
                    severity=IssueSeverity.FATAL,
                    message="CSV could not be read",
                    context={"error_type": type(exc).__name__},
                )
            ],
        )

    columns, column_issues = _match_columns(list(sample.columns))
    issues.extend(column_issues)
    filename_instrument, filename_interval = infer_filename_metadata(path)

    content_instrument: str | None = None
    if columns.instrument:
        values = sample[columns.instrument].dropna().str.strip().unique().tolist()
        if len(values) == 1:
            content_instrument = str(values[0])
        elif len(values) > 1:
            issues.append(
                ValidationIssue(
                    code="conflicting_instrument_metadata",
                    severity=IssueSeverity.ERROR,
                    message="Instrument column contains multiple values",
                    context={"sample_values": values[:10]},
                )
            )
    if content_instrument and filename_instrument:
        if _normalized(content_instrument) != _normalized(filename_instrument):
            issues.append(
                ValidationIssue(
                    code="conflicting_instrument_metadata",
                    severity=IssueSeverity.ERROR,
                    message="Filename and instrument column disagree",
                    context={"filename": filename_instrument, "column": content_instrument},
                )
            )

    content_interval = infer_interval(sample[columns.timestamp]) if columns.timestamp else None
    # A filename interval remains the candidate contract. Content spacing validates it;
    # missing/irregular rows must not redefine the interval silently.
    interval = filename_interval or content_interval
    if content_interval and filename_interval and content_interval != filename_interval:
        issues.append(
            ValidationIssue(
                code="conflicting_interval_metadata",
                severity=IssueSeverity.ERROR,
                message="Filename interval disagrees with timestamp spacing",
                context={"filename": filename_interval, "content": content_interval},
            )
        )

    exchange: str | None = None
    if columns.exchange:
        exchanges = sample[columns.exchange].dropna().str.strip().unique().tolist()
        if len(exchanges) == 1:
            exchange = str(exchanges[0])
        elif len(exchanges) > 1:
            issues.append(
                ValidationIssue(
                    code="conflicting_exchange_metadata",
                    severity=IssueSeverity.ERROR,
                    message="Exchange column contains multiple values",
                )
            )

    required = (columns.timestamp, columns.open, columns.high, columns.low, columns.close)
    requires_configuration = any(value is None for value in required) or interval is None
    requires_configuration |= any(
        issue.severity in {IssueSeverity.ERROR, IssueSeverity.FATAL} for issue in issues
    )
    return DatasetCandidate(
        source_file=path,
        instrument=content_instrument or filename_instrument,
        exchange=exchange,
        interval=interval,
        timezone=timezone,
        columns=columns,
        requires_configuration=requires_configuration,
        discovery_issues=issues,
    )
