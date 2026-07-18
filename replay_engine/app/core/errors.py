from __future__ import annotations

from typing import Any


class ReplayEngineError(Exception):
    code = "replay_engine_error"
    status_code = 400

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class NotFoundError(ReplayEngineError):
    code = "not_found"
    status_code = 404


class ConflictError(ReplayEngineError):
    code = "invalid_state_transition"
    status_code = 409


class CapacityError(ReplayEngineError):
    code = "replay_capacity_exceeded"
    status_code = 429


class DatasetNotReplayableError(ReplayEngineError):
    code = "dataset_not_replayable"
    status_code = 422


class PathSecurityError(ReplayEngineError):
    code = "path_not_allowed"
    status_code = 403


class ConsumerDisconnectedError(ReplayEngineError):
    code = "consumer_disconnected"
    status_code = 409
