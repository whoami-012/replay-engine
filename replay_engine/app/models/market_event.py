from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import date, datetime
from decimal import Decimal
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class MarketEvent(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_type: Literal["candle.closed"] = "candle.closed"
    replay_id: str = Field(min_length=1, max_length=64)
    sequence: int = Field(ge=1)
    instrument: str = Field(min_length=1, max_length=128)
    exchange: str | None = Field(default=None, max_length=32)
    interval: str = Field(min_length=1, max_length=16)
    market_time: datetime
    emitted_at: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal | None = None
    open_interest: Decimal | None = None
    source_dataset_id: str
    session_date: date
    is_session_complete: bool | None = None

    @field_validator("market_time", "emitted_at")
    @classmethod
    def require_aware_datetime(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("datetime must be timezone-aware")
        return value

    @model_validator(mode="after")
    def validate_ohlc(self) -> MarketEvent:
        if not (self.low <= self.open <= self.high and self.low <= self.close <= self.high):
            raise ValueError("invalid OHLC relationship")
        return self


class MarketSubscription(BaseModel):
    model_config = ConfigDict(frozen=True)

    dataset_ids: list[str] = Field(min_length=1, max_length=100)
    instruments: list[str] | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None
    mode: Literal["realtime", "accelerated", "maximum", "step"] = "maximum"
    speed: float = Field(default=1.0, gt=0, le=1_000_000)

    @model_validator(mode="after")
    def validate_window(self) -> MarketSubscription:
        for value in (self.start_time, self.end_time):
            if value is not None and (value.tzinfo is None or value.utcoffset() is None):
                raise ValueError("start_time and end_time must be timezone-aware")
        if self.start_time and self.end_time and self.start_time > self.end_time:
            raise ValueError("start_time must not be after end_time")
        if self.mode == "accelerated" and self.speed <= 1:
            raise ValueError("accelerated mode requires speed > 1")
        return self


class MarketDataProvider(Protocol):
    async def stream(self, subscription: MarketSubscription) -> AsyncIterator[MarketEvent]: ...
