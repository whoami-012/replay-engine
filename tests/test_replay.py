from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from replay_engine.app.core.errors import ConflictError
from replay_engine.app.models.market_event import MarketEvent
from replay_engine.app.models.replay import LifecycleEvent, ReplayCreate, ReplayMode, ReplayState
from replay_engine.app.replay.clock import ReplayClock, TestClock
from replay_engine.app.replay.scheduler import replay_delay
from replay_engine.app.replay.session import ReplaySession


def row(
    timestamp: datetime, instrument: str = "AAA", dataset_id: str = "dataset"
) -> dict[str, Any]:
    return {
        "instrument": instrument,
        "exchange": "NSE",
        "interval": "5m",
        "timestamp": timestamp,
        "open": Decimal("100"),
        "high": Decimal("102"),
        "low": Decimal("99"),
        "close": Decimal("101"),
        "volume": Decimal("10"),
        "open_interest": None,
        "dataset_id": dataset_id,
        "session_date": date(2025, 6, 2),
        "is_session_complete": False,
    }


class BlockingClock:
    def __init__(self) -> None:
        self.current = datetime(2025, 1, 1, tzinfo=UTC)
        self.sleep_started = asyncio.Event()
        self.release = asyncio.Event()

    def now(self) -> datetime:
        return self.current

    async def sleep(self, seconds: float) -> None:
        self.sleep_started.set()
        await self.release.wait()
        self.current += timedelta(seconds=seconds)


async def collect(session: ReplaySession) -> list[MarketEvent]:
    subscriber_id, queue = await session.subscribe()
    events: list[MarketEvent] = []
    try:
        await session.start()
        while True:
            message = await queue.get()
            if isinstance(message, MarketEvent):
                events.append(message)
            elif isinstance(message, LifecycleEvent) and message.state == ReplayState.COMPLETED:
                return events
    finally:
        session.unsubscribe(subscriber_id)


@pytest.mark.asyncio
async def test_chronological_and_stable_equal_timestamp_order() -> None:
    start = datetime(2025, 6, 2, 9, 15, tzinfo=UTC)
    rows = [row(start, "AAA", "b"), row(start, "BBB", "a"), row(start + timedelta(minutes=5))]
    session = ReplaySession(
        "a" * 24,
        ReplayCreate(dataset_ids=["x"]),
        rows,
        queue_capacity=16,
        clock=ReplayClock(TestClock()),
    )
    events = await collect(session)
    assert [(event.market_time, event.instrument) for event in events] == [
        (start, "AAA"),
        (start, "BBB"),
        (start + timedelta(minutes=5), "AAA"),
    ]
    assert [event.sequence for event in events] == [1, 2, 3]


def test_speed_calculation() -> None:
    start = datetime(2025, 1, 1, tzinfo=UTC)
    end = start + timedelta(seconds=120)
    assert replay_delay(start, end, ReplayMode.REALTIME, 1) == 120
    assert replay_delay(start, end, ReplayMode.ACCELERATED, 60) == 2
    assert replay_delay(start, end, ReplayMode.MAXIMUM, 1) == 0


@pytest.mark.asyncio
async def test_step_pause_resume_seek_and_future_isolation() -> None:
    start = datetime(2025, 6, 2, 9, 15, tzinfo=UTC)
    session = ReplaySession(
        "b" * 24,
        ReplayCreate(dataset_ids=["x"], mode=ReplayMode.STEP),
        [row(start), row(start + timedelta(minutes=5)), row(start + timedelta(minutes=10))],
        queue_capacity=16,
        clock=ReplayClock(TestClock()),
    )
    subscriber_id, queue = await session.subscribe()
    await session.seek(start + timedelta(minutes=5))
    assert session.view().progress.current_market_time is None
    await session.start()
    await session.pause()
    with pytest.raises(ConflictError):
        await session.step()
    await session.resume()
    await session.step()
    event = None
    for _ in range(5):
        message = await asyncio.wait_for(queue.get(), 1)
        if isinstance(message, MarketEvent):
            event = message
            break
    assert event is not None
    assert event.market_time == start + timedelta(minutes=5)
    assert session.view().progress.current_market_time == event.market_time
    assert not hasattr(session.view(), "future_rows")
    assert queue.empty()
    await session.stop()
    session.unsubscribe(subscriber_id)


@pytest.mark.asyncio
async def test_invalid_state_transitions_and_stop() -> None:
    start = datetime(2025, 6, 2, tzinfo=UTC)
    session = ReplaySession(
        "c" * 24,
        ReplayCreate(dataset_ids=["x"], mode=ReplayMode.STEP),
        [row(start)],
        queue_capacity=4,
    )
    with pytest.raises(ConflictError):
        await session.pause()
    await session.start()
    await session.stop()
    assert session.state == ReplayState.STOPPED
    with pytest.raises(ConflictError):
        await session.resume()


@pytest.mark.asyncio
async def test_bounded_queue_applies_backpressure_without_drop() -> None:
    start = datetime(2025, 6, 2, tzinfo=UTC)
    session = ReplaySession(
        "d" * 24,
        ReplayCreate(dataset_ids=["x"]),
        [row(start), row(start + timedelta(minutes=5))],
        queue_capacity=1,
    )
    subscriber_id, queue = await session.subscribe()
    await session.start()
    await asyncio.sleep(0)
    assert queue.qsize() == 1
    assert session.state == ReplayState.RUNNING
    received = []
    while session.state != ReplayState.COMPLETED or not queue.empty():
        message = await asyncio.wait_for(queue.get(), 1)
        if isinstance(message, MarketEvent):
            received.append(message)
        await asyncio.sleep(0)
    assert len(received) == 2
    session.unsubscribe(subscriber_id)


@pytest.mark.asyncio
async def test_pause_interrupts_active_realtime_delay() -> None:
    start = datetime(2025, 6, 2, tzinfo=UTC)
    system_clock = BlockingClock()
    session = ReplaySession(
        "1" * 24,
        ReplayCreate(dataset_ids=["x"], mode=ReplayMode.REALTIME),
        [row(start), row(start + timedelta(hours=1))],
        queue_capacity=16,
        clock=ReplayClock(system_clock),
    )
    subscriber_id, queue = await session.subscribe()
    await session.start()
    while True:
        message = await asyncio.wait_for(queue.get(), 1)
        if isinstance(message, MarketEvent):
            break
    await asyncio.wait_for(system_clock.sleep_started.wait(), 1)
    await asyncio.wait_for(session.pause(), 1)
    assert session.state == ReplayState.PAUSED
    await session.resume()
    system_clock.release.set()
    await asyncio.wait_for(session.wait(), 1)
    assert session.state == ReplayState.COMPLETED
    session.unsubscribe(subscriber_id)


@pytest.mark.asyncio
async def test_completion_and_deterministic_output() -> None:
    start = datetime(2025, 6, 2, tzinfo=UTC)
    rows = [row(start), row(start + timedelta(minutes=5))]
    outputs = []
    for replay_id in ("e" * 24, "f" * 24):
        session = ReplaySession(
            replay_id,
            ReplayCreate(dataset_ids=["x"]),
            rows,
            queue_capacity=8,
            clock=ReplayClock(TestClock()),
        )
        events = await collect(session)
        outputs.append(
            [
                (event.sequence, event.market_time, event.source_dataset_id, event.close)
                for event in events
            ]
        )
    assert outputs[0] == outputs[1]
