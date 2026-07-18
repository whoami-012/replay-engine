from typing import cast

from fastapi import Request

from replay_engine.app.datasets.discovery import DatasetDiscovery
from replay_engine.app.datasets.normalization import DatasetNormalizer
from replay_engine.app.datasets.registry import DatasetRegistry
from replay_engine.app.replay.manager import ReplayManager


def registry(request: Request) -> DatasetRegistry:
    return cast(DatasetRegistry, request.app.state.registry)


def discovery(request: Request) -> DatasetDiscovery:
    return cast(DatasetDiscovery, request.app.state.discovery)


def normalizer(request: Request) -> DatasetNormalizer:
    return cast(DatasetNormalizer, request.app.state.normalizer)


def manager(request: Request) -> ReplayManager:
    return cast(ReplayManager, request.app.state.manager)
