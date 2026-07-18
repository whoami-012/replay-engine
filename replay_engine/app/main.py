from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from replay_engine.app.api import datasets, replays, websocket
from replay_engine.app.core.config import Settings, load_settings
from replay_engine.app.core.errors import ReplayEngineError
from replay_engine.app.core.logging import configure_logging
from replay_engine.app.datasets.discovery import DatasetDiscovery
from replay_engine.app.datasets.normalization import DatasetNormalizer
from replay_engine.app.datasets.readers import ParquetDatasetReader
from replay_engine.app.datasets.registry import DatasetRegistry
from replay_engine.app.replay.manager import ReplayManager


def _error_payload(
    code: str, message: str, details: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {"error": {"code": code, "message": message, "details": details or {}}}


def create_app(settings: Settings | None = None) -> FastAPI:
    runtime_settings = (settings or load_settings()).resolved()
    configure_logging()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        runtime_settings.create_directories()
        registry = DatasetRegistry(runtime_settings.manifest_dir)
        registry.load()
        application.state.settings = runtime_settings
        application.state.registry = registry
        application.state.discovery = DatasetDiscovery(
            runtime_settings.raw_data_dir, runtime_settings.default_timezone
        )
        application.state.normalizer = DatasetNormalizer(
            runtime_settings.normalized_data_dir,
            runtime_settings.manifest_dir,
            runtime_settings.quarantine_dir,
        )
        application.state.manager = ReplayManager(
            registry,
            ParquetDatasetReader(runtime_settings.normalized_data_dir),
            queue_capacity=runtime_settings.queue_capacity,
            max_sessions=runtime_settings.max_concurrent_replays,
        )
        yield
        await application.state.manager.shutdown()

    application = FastAPI(
        title="StockPilot Replay Engine",
        version="0.1.0",
        lifespan=lifespan,
    )

    @application.middleware("http")
    async def request_size_limit(request: Request, call_next: Any) -> Any:
        content_length = request.headers.get("content-length")
        if content_length and int(content_length) > runtime_settings.max_request_bytes:
            return JSONResponse(
                status_code=413,
                content=_error_payload("request_too_large", "Request body is too large"),
            )
        return await call_next(request)

    @application.exception_handler(ReplayEngineError)
    async def replay_error_handler(_request: Request, exc: ReplayEngineError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content=_error_payload(exc.code, exc.message, exc.details),
        )

    @application.exception_handler(RequestValidationError)
    async def validation_error_handler(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=_error_payload(
                "validation_error", "Request validation failed", {"errors": exc.errors()}
            ),
        )

    @application.exception_handler(Exception)
    async def internal_error_handler(request: Request, exc: Exception) -> JSONResponse:
        logging.getLogger(__name__).exception(
            "unhandled request error",
            extra={
                "context": {
                    "path": request.url.path,
                    "error_type": type(exc).__name__,
                }
            },
        )
        return JSONResponse(
            status_code=500,
            content=_error_payload("internal_error", "An internal error occurred"),
        )

    @application.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": "stockpilot-replay"}

    application.include_router(datasets.router, prefix="/api/v1")
    application.include_router(replays.router, prefix="/api/v1")
    application.include_router(websocket.router, prefix="/api/v1")
    return application


app = create_app()
