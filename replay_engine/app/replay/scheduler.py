from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import datetime
from itertools import groupby
from typing import Any

from replay_engine.app.models.replay import ReplayMode


def timestamp_groups(
    rows: Sequence[dict[str, Any]], start_index: int = 0
) -> Iterator[tuple[datetime, list[dict[str, Any]], int]]:
    indexed = enumerate(rows[start_index:], start=start_index)
    for timestamp, group in groupby(indexed, key=lambda item: item[1]["timestamp"]):
        values = list(group)
        yield timestamp, [row for _, row in values], values[-1][0] + 1


def replay_delay(
    previous: datetime | None,
    current: datetime,
    mode: ReplayMode,
    speed: float,
) -> float:
    if previous is None or mode in {ReplayMode.MAXIMUM, ReplayMode.STEP}:
        return 0.0
    historical_seconds = max(0.0, (current - previous).total_seconds())
    if mode == ReplayMode.REALTIME:
        return historical_seconds
    return historical_seconds / speed
