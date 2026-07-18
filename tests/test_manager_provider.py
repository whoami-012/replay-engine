from __future__ import annotations

import asyncio
from datetime import datetime

import pytest

from replay_engine.app.core.config import Settings
from replay_engine.app.datasets.normalization import DatasetNormalizer
from replay_engine.app.datasets.readers import ParquetDatasetReader
from replay_engine.app.datasets.registry import DatasetRegistry
from replay_engine.app.datasets.schema_detection import detect_schema
from replay_engine.app.models.market_event import MarketSubscription
from replay_engine.app.models.replay import ReplayCreate, ReplayMode, ReplayState
from replay_engine.app.replay.manager import ReplayManager
from replay_engine.app.replay.provider import ReplayMarketDataProvider


def build_manager(settings: Settings, paths: list[object]) -> tuple[ReplayManager, list[str]]:
    registry = DatasetRegistry(settings.manifest_dir)
    normalizer = DatasetNormalizer(
        settings.normalized_data_dir, settings.manifest_dir, settings.quarantine_dir
    )
    dataset_ids = []
    for path in paths:
        manifest = normalizer.normalize(detect_schema(path, "Asia/Kolkata"))  # type: ignore[arg-type]
        registry.add(manifest)
        dataset_ids.append(manifest.dataset_id)
    manager = ReplayManager(
        registry,
        ParquetDatasetReader(settings.normalized_data_dir),
        queue_capacity=8,
        max_sessions=4,
    )
    return manager, dataset_ids


@pytest.mark.asyncio
async def test_internal_provider_applies_inclusive_bounds_and_no_future_rows(
    settings: Settings, csv_writer: object
) -> None:
    path = csv_writer(  # type: ignore[operator]
        "PROVIDER_5minute.csv",
        [
            "2025-06-02 09:15:00,100,102,99,101,10,NSE",
            "2025-06-02 09:20:00,101,103,100,102,11,NSE",
            "2025-06-02 09:25:00,102,104,101,103,12,NSE",
        ],
    )
    manager, dataset_ids = build_manager(settings, [path])
    boundary = datetime.fromisoformat("2025-06-02T09:20:00+05:30")
    provider = ReplayMarketDataProvider(manager)
    events = [
        event
        async for event in provider.stream(
            MarketSubscription(dataset_ids=dataset_ids, end_time=boundary, mode="maximum")
        )
    ]
    assert [event.market_time for event in events] == [
        datetime.fromisoformat("2025-06-02T09:15:00+05:30"),
        boundary,
    ]
    assert all(event.market_time <= boundary for event in events)
    assert events[0].is_session_complete is None
    assert events[-1].is_session_complete is None


@pytest.mark.asyncio
async def test_multiple_concurrent_sessions_are_isolated(
    settings: Settings, csv_writer: object
) -> None:
    first = csv_writer(  # type: ignore[operator]
        "FIRST_5minute.csv",
        [
            "2025-06-02 09:15:00,100,102,99,101,10,NSE",
            "2025-06-02 09:20:00,101,103,100,102,11,NSE",
        ],
    )
    second = csv_writer(  # type: ignore[operator]
        "SECOND_5minute.csv",
        [
            "2025-06-02 09:15:00,200,202,199,201,20,NSE",
            "2025-06-02 09:20:00,201,203,200,202,21,NSE",
        ],
    )
    manager, dataset_ids = build_manager(settings, [first, second])
    provider = ReplayMarketDataProvider(manager)

    async def consume(dataset_id: str) -> list[str]:
        return [
            event.instrument
            async for event in provider.stream(
                MarketSubscription(dataset_ids=[dataset_id], mode="maximum")
            )
        ]

    outputs = await asyncio.gather(*(consume(dataset_id) for dataset_id in dataset_ids))
    assert outputs == [["FIRST", "FIRST"], ["SECOND", "SECOND"]]
    assert len({view.replay_id for view in manager.list()}) == 2
    assert all(view.state == ReplayState.COMPLETED for view in manager.list())


@pytest.mark.asyncio
async def test_seek_while_paused_discards_pre_seek_group(
    settings: Settings, csv_writer: object
) -> None:
    path = csv_writer(  # type: ignore[operator]
        "SEEK_5minute.csv",
        [
            "2025-06-02 09:15:00,100,102,99,101,10,NSE",
            "2025-06-02 09:20:00,101,103,100,102,11,NSE",
            "2025-06-02 09:25:00,102,104,101,103,12,NSE",
        ],
    )
    manager, dataset_ids = build_manager(settings, [path])
    session = await manager.create(ReplayCreate(dataset_ids=dataset_ids, mode=ReplayMode.STEP))
    subscriber_id, queue = await session.subscribe()
    await session.start()
    await asyncio.sleep(0)
    await session.pause()
    target = datetime.fromisoformat("2025-06-02T09:25:00+05:30")
    await session.seek(target)
    await session.resume()
    await session.step()
    market_time = None
    for _ in range(8):
        message = await asyncio.wait_for(queue.get(), 1)
        if getattr(message, "event_type", None) == "candle.closed":
            market_time = message.market_time  # type: ignore[union-attr]
            break
    assert market_time == target
    session.unsubscribe(subscriber_id)
    await manager.shutdown()


@pytest.mark.asyncio
async def test_shutdown_cleans_up_blocked_step_session(
    settings: Settings, csv_writer: object
) -> None:
    path = csv_writer(  # type: ignore[operator]
        "SHUTDOWN_5minute.csv", ["2025-06-02 09:15:00,1,2,0,1,1,NSE"]
    )
    manager, dataset_ids = build_manager(settings, [path])
    session = await manager.create(ReplayCreate(dataset_ids=dataset_ids, mode=ReplayMode.STEP))
    await session.start()
    await manager.shutdown()
    assert session.state == ReplayState.STOPPED


def test_registry_reload_preserves_manifest(settings: Settings, csv_writer: object) -> None:
    path = csv_writer(  # type: ignore[operator]
        "RELOAD_day.csv", ["2025-06-02,1,2,0,1,1,NSE"]
    )
    _, dataset_ids = build_manager(settings, [path])
    registry = DatasetRegistry(settings.manifest_dir)
    registry.load()
    assert registry.get(dataset_ids[0]).dataset_id == dataset_ids[0]
