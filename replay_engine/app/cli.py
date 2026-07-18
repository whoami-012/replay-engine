from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Annotated, Any

import typer

from replay_engine.app.core.config import load_settings
from replay_engine.app.core.errors import ReplayEngineError
from replay_engine.app.datasets.discovery import DatasetDiscovery
from replay_engine.app.datasets.normalization import DatasetNormalizer
from replay_engine.app.datasets.readers import ParquetDatasetReader
from replay_engine.app.datasets.registry import DatasetRegistry
from replay_engine.app.datasets.validation import DatasetValidator
from replay_engine.app.models.market_event import MarketEvent
from replay_engine.app.models.replay import LifecycleEvent, ReplayCreate, ReplayMode, ReplayState
from replay_engine.app.replay.manager import ReplayManager

app = typer.Typer(no_args_is_help=True, help="StockPilot historical market-data replay")
datasets_app = typer.Typer(no_args_is_help=True)
replay_app = typer.Typer(no_args_is_help=True)
app.add_typer(datasets_app, name="datasets")
app.add_typer(replay_app, name="replay")


def _services() -> tuple[Any, ...]:
    settings = load_settings()
    settings.create_directories()
    store = DatasetRegistry(settings.manifest_dir)
    store.load()
    scanner = DatasetDiscovery(settings.raw_data_dir, settings.default_timezone)
    normalizer = DatasetNormalizer(
        settings.normalized_data_dir, settings.manifest_dir, settings.quarantine_dir
    )
    manager = ReplayManager(
        store,
        ParquetDatasetReader(settings.normalized_data_dir),
        queue_capacity=settings.queue_capacity,
        max_sessions=settings.max_concurrent_replays,
    )
    return settings, store, scanner, normalizer, manager


def _emit(value: Any, as_json: bool) -> None:
    if hasattr(value, "model_dump"):
        value = value.model_dump(mode="json")
    if as_json:
        typer.echo(json.dumps(value, default=str, separators=(",", ":")))
    elif isinstance(value, list):
        for item in value:
            _emit(item, False)
    elif isinstance(value, dict):
        typer.echo("  ".join(f"{key}={val}" for key, val in value.items()))
    else:
        typer.echo(str(value))


@datasets_app.command("scan")
def datasets_scan(
    directory: Annotated[Path | None, typer.Argument()] = None,
    json_output: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    _, _, scanner, _, _ = _services()
    try:
        candidates = scanner.scan(directory)
        _emit([candidate.model_dump(mode="json") for candidate in candidates], json_output)
    except ReplayEngineError as exc:
        typer.echo(exc.message, err=True)
        raise typer.Exit(1) from exc


@datasets_app.command("validate")
def datasets_validate(
    json_output: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    _, _, scanner, _, _ = _services()
    validator = DatasetValidator()
    results = [validator.validate(candidate).result for candidate in scanner.scan()]
    _emit([result.model_dump(mode="json") for result in results], json_output)
    if any(result.fatal for result in results):
        raise typer.Exit(2)


@datasets_app.command("normalize")
def datasets_normalize(
    json_output: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    _, store, scanner, normalizer, _ = _services()
    manifests = []
    for candidate in scanner.scan():
        try:
            manifest = normalizer.normalize(candidate)
            store.add(manifest)
            manifests.append(manifest)
        except ReplayEngineError as exc:
            _emit({"source_file": str(candidate.source_file), "error": exc.message}, json_output)
    _emit([manifest.model_dump(mode="json") for manifest in manifests], json_output)


@datasets_app.command("list")
def datasets_list(
    json_output: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    _, store, _, _, _ = _services()
    _emit([manifest.model_dump(mode="json") for manifest in store.list()], json_output)


async def _run_replay(
    dataset_ids: list[str], mode: ReplayMode, speed: float, as_json: bool
) -> None:
    _, _, _, _, manager = _services()
    session = await manager.create(ReplayCreate(dataset_ids=dataset_ids, mode=mode, speed=speed))
    subscriber_id, queue = await session.subscribe()
    try:
        await session.start()
        while True:
            message = await queue.get()
            if isinstance(message, MarketEvent):
                _emit(message, as_json)
            elif isinstance(message, LifecycleEvent):
                _emit(message, as_json)
                if message.state in {
                    ReplayState.COMPLETED,
                    ReplayState.STOPPED,
                    ReplayState.FAILED,
                }:
                    break
    finally:
        session.unsubscribe(subscriber_id)
        await manager.shutdown()


@replay_app.command("start")
def replay_start(
    dataset_id: Annotated[list[str], typer.Option("--dataset-id")],
    mode: Annotated[ReplayMode, typer.Option()] = ReplayMode.MAXIMUM,
    speed: Annotated[float, typer.Option()] = 1.0,
    json_output: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    asyncio.run(_run_replay(dataset_id, mode, speed, json_output))


@replay_app.command("inspect")
def replay_inspect(
    replay_id: Annotated[str, typer.Argument()],
    json_output: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    _, _, _, _, manager = _services()
    try:
        _emit(manager.get(replay_id).view(), json_output)
    except ReplayEngineError as exc:
        typer.echo(exc.message, err=True)
        raise typer.Exit(1) from exc


if __name__ == "__main__":
    app()
