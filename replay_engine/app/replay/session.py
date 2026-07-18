from __future__ import annotations

import asyncio
import bisect
import logging
import secrets
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from replay_engine.app.core.errors import ConflictError, ConsumerDisconnectedError
from replay_engine.app.core.logging import log_context
from replay_engine.app.models.market_event import MarketEvent
from replay_engine.app.models.replay import (
    LifecycleEvent,
    ReplayCreate,
    ReplayMode,
    ReplayProgress,
    ReplayState,
    ReplayView,
)
from replay_engine.app.replay.clock import ReplayClock
from replay_engine.app.replay.scheduler import replay_delay, timestamp_groups

type StreamMessage = MarketEvent | LifecycleEvent


@dataclass(slots=True)
class _Subscriber:
    queue: asyncio.Queue[StreamMessage]
    connected: bool = True


class ReplaySession:
    def __init__(
        self,
        replay_id: str,
        request: ReplayCreate,
        rows: list[dict[str, Any]],
        *,
        queue_capacity: int,
        clock: ReplayClock | None = None,
    ) -> None:
        self.replay_id = replay_id
        self.request = request
        self._rows = tuple(rows)
        self._timestamps = tuple(row["timestamp"] for row in rows)
        self._queue_capacity = queue_capacity
        self.clock = clock or ReplayClock()
        self.state = ReplayState.CREATED
        self.created_at = self.clock.now()
        self.error: str | None = None
        self._cursor = 0
        self._sequence = 0
        self._emitted_since_seek = 0
        self._position_generation = 0
        self._current_market_time: datetime | None = None
        self._task: asyncio.Task[None] | None = None
        self._run_gate = asyncio.Event()
        self._control_changed = asyncio.Event()
        self._step_tokens = asyncio.Semaphore(0)
        self._subscribers: dict[str, _Subscriber] = {}
        self._lock = asyncio.Lock()
        self._logger = logging.getLogger(__name__)

    def view(self) -> ReplayView:
        total = len(self._rows)
        return ReplayView(
            replay_id=self.replay_id,
            state=self.state,
            request=self.request,
            progress=ReplayProgress(
                emitted_events=self._emitted_since_seek,
                total_events=total,
                progress_percent=(100.0 * self._cursor / total if total else 100.0),
                current_market_time=self._current_market_time,
            ),
            created_at=self.created_at,
            error=self.error,
        )

    async def subscribe(self) -> tuple[str, asyncio.Queue[StreamMessage]]:
        subscriber_id = secrets.token_hex(12)
        queue: asyncio.Queue[StreamMessage] = asyncio.Queue(maxsize=self._queue_capacity)
        self._subscribers[subscriber_id] = _Subscriber(queue=queue)
        return subscriber_id, queue

    def unsubscribe(self, subscriber_id: str) -> None:
        subscriber = self._subscribers.pop(subscriber_id, None)
        if subscriber is None:
            return
        subscriber.connected = False
        # Unblock an in-flight bounded put without retaining old events.
        while not subscriber.queue.empty():
            try:
                subscriber.queue.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def start(self) -> None:
        async with self._lock:
            if self.state != ReplayState.CREATED:
                raise ConflictError(f"Cannot start replay from state {self.state}")
            self.state = ReplayState.RUNNING
            self._run_gate.set()
            await self._publish_lifecycle("replay.started")
            self._task = asyncio.create_task(self._run(), name=f"replay-{self.replay_id}")

    async def pause(self) -> None:
        async with self._lock:
            if self.state != ReplayState.RUNNING:
                raise ConflictError(f"Cannot pause replay from state {self.state}")
            self.state = ReplayState.PAUSED
            self._run_gate.clear()
            self._control_changed.set()
            await self._publish_lifecycle("replay.paused")

    async def resume(self) -> None:
        async with self._lock:
            if self.state != ReplayState.PAUSED:
                raise ConflictError(f"Cannot resume replay from state {self.state}")
            self.state = ReplayState.RUNNING
            self._run_gate.set()
            self._control_changed.set()
            await self._publish_lifecycle("replay.resumed")

    async def stop(self) -> None:
        async with self._lock:
            if self.state not in {ReplayState.CREATED, ReplayState.RUNNING, ReplayState.PAUSED}:
                raise ConflictError(f"Cannot stop replay from state {self.state}")
            self.state = ReplayState.STOPPED
            self._run_gate.set()
            self._control_changed.set()
            task = self._task
            if task is not None and task is not asyncio.current_task():
                task.cancel()
            await self._publish_lifecycle("replay.stopped")
        if task is not None and task is not asyncio.current_task():
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def restart(self) -> None:
        async with self._lock:
            if self.state not in {ReplayState.COMPLETED, ReplayState.STOPPED, ReplayState.FAILED}:
                raise ConflictError(f"Cannot restart replay from state {self.state}")
            self.state = ReplayState.CREATED
            self.error = None
            self._cursor = 0
            self._emitted_since_seek = 0
            self._position_generation += 1
            self._current_market_time = None
            self.clock.set_market_time(None)
            self._control_changed.set()
        await self.start()

    async def seek(self, timestamp: datetime) -> None:
        async with self._lock:
            if self.state not in {ReplayState.CREATED, ReplayState.PAUSED}:
                raise ConflictError("Seek is allowed only before start or while paused")
            self._cursor = bisect.bisect_left(self._timestamps, timestamp)
            self._emitted_since_seek = 0
            self._position_generation += 1
            self._current_market_time = None
            self.clock.set_market_time(None)
            self._control_changed.set()
            await self._publish_lifecycle(
                "replay.seeked", details={"timestamp": timestamp.isoformat()}
            )

    async def step(self) -> None:
        if self.request.mode != ReplayMode.STEP:
            raise ConflictError("Step is available only for step-mode replays")
        if self.state != ReplayState.RUNNING:
            raise ConflictError(f"Cannot step replay from state {self.state}")
        self._step_tokens.release()

    async def wait(self) -> None:
        if self._task is not None:
            await self._task

    def _is_stopped(self) -> bool:
        return self.state == ReplayState.STOPPED

    async def _run(self) -> None:
        previous_timestamp: datetime | None = None
        try:
            while self._cursor < len(self._rows):
                await self._run_gate.wait()
                if self._is_stopped():
                    return
                group_iterator = timestamp_groups(self._rows, self._cursor)
                timestamp, rows, next_cursor = next(group_iterator)
                generation = self._position_generation
                if self.request.mode == ReplayMode.STEP:
                    await self._step_tokens.acquire()
                delay = replay_delay(
                    previous_timestamp, timestamp, self.request.mode, self.request.speed
                )
                if delay and not await self._sleep_with_control(delay, generation):
                    previous_timestamp = None
                    continue
                await self._run_gate.wait()
                if self._is_stopped():
                    return
                if generation != self._position_generation:
                    if self.request.mode == ReplayMode.STEP:
                        self._step_tokens.release()
                    previous_timestamp = None
                    continue
                self.clock.set_market_time(timestamp)
                self._current_market_time = timestamp
                for row in rows:
                    self._sequence += 1
                    event = MarketEvent(
                        replay_id=self.replay_id,
                        sequence=self._sequence,
                        instrument=row["instrument"],
                        exchange=row["exchange"],
                        interval=row["interval"],
                        market_time=timestamp,
                        emitted_at=self.clock.now(),
                        open=row["open"],
                        high=row["high"],
                        low=row["low"],
                        close=row["close"],
                        volume=row["volume"],
                        open_interest=row["open_interest"],
                        source_dataset_id=row["dataset_id"],
                        session_date=row["session_date"],
                        is_session_complete=row["is_session_complete"],
                    )
                    await self._publish(event)
                    self._emitted_since_seek += 1
                    log_context(
                        self._logger,
                        logging.DEBUG,
                        "market event emitted",
                        replay_id=self.replay_id,
                        state=self.state,
                        instrument=event.instrument,
                        interval=event.interval,
                        market_timestamp=event.market_time,
                        sequence=event.sequence,
                    )
                self._cursor = next_cursor
                previous_timestamp = timestamp
                log_context(
                    self._logger,
                    logging.DEBUG,
                    "replay timestamp emitted",
                    replay_id=self.replay_id,
                    state=self.state,
                    market_timestamp=timestamp,
                    sequence=self._sequence,
                    progress=self.view().progress.progress_percent,
                )
                if self.request.mode == ReplayMode.MAXIMUM:
                    await asyncio.sleep(0)
            self.state = ReplayState.COMPLETED
            await self._publish_lifecycle("replay.completed")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.state = ReplayState.FAILED
            self.error = "Replay execution failed"
            self._logger.exception(
                "replay failed",
                extra={
                    "context": {
                        "replay_id": self.replay_id,
                        "state": self.state,
                        "error_type": type(exc).__name__,
                    }
                },
            )
            await self._publish_lifecycle(
                "replay.failed", details={"message": "Replay execution failed"}
            )

    async def _sleep_with_control(self, seconds: float, generation: int) -> bool:
        """Sleep replay time while making pause, stop, and seek immediately observable."""
        remaining = seconds
        while remaining > 0:
            started_at = self.clock.now()
            sleep_task = asyncio.create_task(self.clock.sleep(remaining))
            control_task = asyncio.create_task(self._control_changed.wait())
            done, pending = await asyncio.wait(
                {sleep_task, control_task}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if sleep_task in done:
                return True
            self._control_changed.clear()
            elapsed = max(0.0, (self.clock.now() - started_at).total_seconds())
            remaining = max(0.0, remaining - elapsed)
            await self._run_gate.wait()
            if self._is_stopped() or generation != self._position_generation:
                return False
        return True

    async def _publish_lifecycle(
        self, event_type: Any, *, details: dict[str, Any] | None = None
    ) -> None:
        await self._publish(
            LifecycleEvent(
                event_type=event_type,
                replay_id=self.replay_id,
                emitted_at=self.clock.now(),
                state=self.state,
                details=details or {},
            )
        )

    async def _publish(self, message: StreamMessage) -> None:
        for subscriber_id, subscriber in list(self._subscribers.items()):
            if not subscriber.connected:
                self._subscribers.pop(subscriber_id, None)
                continue
            try:
                await subscriber.queue.put(message)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                subscriber.connected = False
                raise ConsumerDisconnectedError("Replay consumer failed") from exc
