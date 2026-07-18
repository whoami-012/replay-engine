from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class ReplayState(StrEnum):
    CREATED = "created"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    STOPPED = "stopped"
    FAILED = "failed"


class ReplayMode(StrEnum):
    REALTIME = "realtime"
    ACCELERATED = "accelerated"
    MAXIMUM = "maximum"
    STEP = "step"


class ReplayCreate(BaseModel):
    model_config = ConfigDict(frozen=True)

    dataset_ids: list[str] = Field(min_length=1, max_length=100)
    instruments: list[str] | None = Field(default=None, max_length=100)
    start_time: datetime | None = None
    end_time: datetime | None = None
    mode: ReplayMode = ReplayMode.MAXIMUM
    speed: float = Field(default=1.0, gt=0, le=1_000_000)

    @field_validator("start_time", "end_time")
    @classmethod
    def require_aware(cls, value: datetime | None) -> datetime | None:
        if value is not None and (value.tzinfo is None or value.utcoffset() is None):
            raise ValueError("replay bounds must be timezone-aware")
        return value

    @model_validator(mode="after")
    def validate_request(self) -> ReplayCreate:
        if self.start_time and self.end_time and self.start_time > self.end_time:
            raise ValueError("start_time must not be after end_time")
        if self.mode == ReplayMode.ACCELERATED and self.speed <= 1:
            raise ValueError("accelerated mode requires speed > 1")
        return self


class SeekRequest(BaseModel):
    timestamp: datetime

    @field_validator("timestamp")
    @classmethod
    def require_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must be timezone-aware")
        return value


class ReplayProgress(BaseModel):
    emitted_events: int = 0
    total_events: int = 0
    progress_percent: float = 0.0
    current_market_time: datetime | None = None


class ReplayView(BaseModel):
    replay_id: str
    state: ReplayState
    request: ReplayCreate
    progress: ReplayProgress
    created_at: datetime
    error: str | None = None


class LifecycleEvent(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_type: Literal[
        "replay.started",
        "replay.paused",
        "replay.resumed",
        "replay.seeked",
        "replay.completed",
        "replay.stopped",
        "replay.failed",
    ]
    replay_id: str
    emitted_at: datetime
    state: ReplayState
    details: dict[str, Any] = Field(default_factory=dict)
