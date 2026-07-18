from __future__ import annotations

import asyncio
import re
import secrets

from replay_engine.app.core.errors import CapacityError, NotFoundError
from replay_engine.app.datasets.readers import ParquetDatasetReader
from replay_engine.app.datasets.registry import DatasetRegistry
from replay_engine.app.models.replay import ReplayCreate, ReplayState, ReplayView
from replay_engine.app.replay.clock import ReplayClock
from replay_engine.app.replay.session import ReplaySession

_REPLAY_ID = re.compile(r"^[a-f0-9]{24}$")


class ReplayManager:
    def __init__(
        self,
        registry: DatasetRegistry,
        reader: ParquetDatasetReader,
        *,
        queue_capacity: int,
        max_sessions: int,
    ) -> None:
        self.registry = registry
        self.reader = reader
        self.queue_capacity = queue_capacity
        self.max_sessions = max_sessions
        self._sessions: dict[str, ReplaySession] = {}
        self._lock = asyncio.Lock()

    async def create(
        self, request: ReplayCreate, *, clock: ReplayClock | None = None
    ) -> ReplaySession:
        async with self._lock:
            active = sum(
                session.state in {ReplayState.CREATED, ReplayState.RUNNING, ReplayState.PAUSED}
                for session in self._sessions.values()
            )
            if active >= self.max_sessions:
                raise CapacityError("Maximum concurrent replay sessions reached")
            manifests = [self.registry.get(dataset_id) for dataset_id in request.dataset_ids]
            rows = self.reader.read(
                manifests,
                instruments=set(request.instruments) if request.instruments else None,
                start_time=request.start_time,
                end_time=request.end_time,
            )
            replay_id = secrets.token_hex(12)
            session = ReplaySession(
                replay_id,
                request,
                rows,
                queue_capacity=self.queue_capacity,
                clock=clock,
            )
            self._sessions[replay_id] = session
            return session

    def get(self, replay_id: str) -> ReplaySession:
        if not _REPLAY_ID.fullmatch(replay_id):
            raise NotFoundError("Replay not found")
        try:
            return self._sessions[replay_id]
        except KeyError as exc:
            raise NotFoundError("Replay not found") from exc

    def list(self) -> list[ReplayView]:
        return [self._sessions[key].view() for key in sorted(self._sessions)]

    async def shutdown(self) -> None:
        sessions = [
            session
            for session in self._sessions.values()
            if session.state in {ReplayState.CREATED, ReplayState.RUNNING, ReplayState.PAUSED}
        ]
        await asyncio.gather(*(session.stop() for session in sessions), return_exceptions=True)
