from __future__ import annotations

from collections.abc import AsyncIterator

from replay_engine.app.models.market_event import (
    MarketDataProvider,
    MarketEvent,
    MarketSubscription,
)
from replay_engine.app.models.replay import LifecycleEvent, ReplayCreate, ReplayState
from replay_engine.app.replay.manager import ReplayManager

__all__ = ["MarketDataProvider", "ReplayMarketDataProvider"]


class ReplayMarketDataProvider:
    """Internal Python provider backed by the same replay core used by API transports."""

    def __init__(self, manager: ReplayManager) -> None:
        self.manager = manager

    async def stream(self, subscription: MarketSubscription) -> AsyncIterator[MarketEvent]:
        request = ReplayCreate(
            dataset_ids=subscription.dataset_ids,
            instruments=subscription.instruments,
            start_time=subscription.start_time,
            end_time=subscription.end_time,
            mode=subscription.mode,
            speed=subscription.speed,
        )
        session = await self.manager.create(request)
        subscriber_id, queue = await session.subscribe()
        try:
            await session.start()
            while True:
                message = await queue.get()
                if isinstance(message, MarketEvent):
                    yield message
                elif isinstance(message, LifecycleEvent) and message.state in {
                    ReplayState.COMPLETED,
                    ReplayState.STOPPED,
                    ReplayState.FAILED,
                }:
                    break
        finally:
            session.unsubscribe(subscriber_id)
            if session.state in {ReplayState.CREATED, ReplayState.RUNNING, ReplayState.PAUSED}:
                await session.stop()
