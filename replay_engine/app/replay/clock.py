from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Protocol


class Clock(Protocol):
    def now(self) -> datetime: ...

    async def sleep(self, seconds: float) -> None: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(max(0.0, seconds))


class ReplayClock:
    """Tracks historical market time separately from wall-clock emission time."""

    def __init__(self, system_clock: Clock | None = None) -> None:
        self._system_clock = system_clock or SystemClock()
        self._market_time: datetime | None = None

    def now(self) -> datetime:
        return self._system_clock.now()

    async def sleep(self, seconds: float) -> None:
        await self._system_clock.sleep(seconds)

    @property
    def market_time(self) -> datetime | None:
        return self._market_time

    def set_market_time(self, value: datetime | None) -> None:
        self._market_time = value


class TestClock:
    __test__ = False

    def __init__(self, current: datetime | None = None) -> None:
        self.current = current or datetime(2025, 1, 1, tzinfo=UTC)
        if self.current.tzinfo is None:
            raise ValueError("TestClock current time must be timezone-aware")
        self.sleeps: list[float] = []

    def now(self) -> datetime:
        return self.current

    async def sleep(self, seconds: float) -> None:
        delay = max(0.0, seconds)
        self.sleeps.append(delay)
        self.current += timedelta(seconds=delay)
        await asyncio.sleep(0)
