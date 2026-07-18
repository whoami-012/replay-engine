from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class IssueSeverity(StrEnum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    FATAL = "fatal"


class ValidationIssue(BaseModel):
    model_config = ConfigDict(frozen=True)

    code: str
    severity: IssueSeverity
    message: str
    row: int | None = None
    context: dict[str, Any] = Field(default_factory=dict)


class ColumnMapping(BaseModel):
    timestamp: str | None = None
    open: str | None = None
    high: str | None = None
    low: str | None = None
    close: str | None = None
    volume: str | None = None
    open_interest: str | None = None
    instrument: str | None = None
    exchange: str | None = None


class DatasetCandidate(BaseModel):
    source_file: Path
    instrument: str | None = None
    exchange: str | None = None
    interval: str | None = None
    timezone: str = "Asia/Kolkata"
    columns: ColumnMapping = Field(default_factory=ColumnMapping)
    requires_configuration: bool = False
    discovery_issues: list[ValidationIssue] = Field(default_factory=list)


class DatasetManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_id: str
    instrument: str
    exchange: str | None
    interval: str
    source_file: str
    normalized_file: str
    timezone: str
    start_time: datetime
    end_time: datetime
    row_count: int = Field(ge=0)
    session_count: int = Field(ge=0)
    complete_session_count: int = Field(ge=0)
    volume_available: bool
    volume_interpretation: str
    quality_status: str
    issues: list[ValidationIssue]
    content_hash: str


class ValidationResult(BaseModel):
    candidate: DatasetCandidate
    issues: list[ValidationIssue]
    row_count: int
    volume_available: bool
    fatal: bool
