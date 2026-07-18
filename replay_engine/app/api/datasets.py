from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, Field

from replay_engine.app.api.dependencies import discovery, normalizer, registry
from replay_engine.app.core.errors import NotFoundError
from replay_engine.app.datasets.discovery import DatasetDiscovery
from replay_engine.app.datasets.normalization import DatasetNormalizer
from replay_engine.app.datasets.registry import DatasetRegistry
from replay_engine.app.models.dataset import DatasetCandidate, DatasetManifest

router = APIRouter(prefix="/datasets", tags=["datasets"])
RegistryDep = Annotated[DatasetRegistry, Depends(registry)]
DiscoveryDep = Annotated[DatasetDiscovery, Depends(discovery)]
NormalizerDep = Annotated[DatasetNormalizer, Depends(normalizer)]


class ScanRequest(BaseModel):
    directory: str | None = Field(default=None, max_length=4096)


class NormalizeRequest(BaseModel):
    source_files: list[str] | None = Field(default=None, max_length=1_000)


class DatasetList(BaseModel):
    normalized: list[DatasetManifest]
    discovered: list[DatasetCandidate]


@router.get("")
async def list_datasets(store: RegistryDep) -> DatasetList:
    return DatasetList(normalized=store.list(), discovered=store.candidates())


@router.post("/scan")
async def scan_datasets(
    body: ScanRequest,
    scanner: DiscoveryDep,
    store: RegistryDep,
) -> list[DatasetCandidate]:
    candidates = await asyncio.to_thread(
        scanner.scan, Path(body.directory) if body.directory else None
    )
    store.register_candidates(candidates)
    return candidates


@router.post("/normalize", status_code=status.HTTP_201_CREATED)
async def normalize_datasets(
    body: NormalizeRequest,
    service: NormalizerDep,
    store: RegistryDep,
) -> list[DatasetManifest]:
    candidates = store.candidates()
    if body.source_files is not None:
        requested = {str(Path(value).expanduser().resolve()) for value in body.source_files}
        candidates = [
            candidate
            for candidate in candidates
            if str(candidate.source_file.resolve()) in requested
        ]
        if len(candidates) != len(requested):
            raise NotFoundError("One or more discovered source files were not found")
    manifests: list[DatasetManifest] = []
    for candidate in candidates:
        manifest = await asyncio.to_thread(service.normalize, candidate)
        store.add(manifest)
        manifests.append(manifest)
    return manifests


@router.get("/{dataset_id}")
async def get_dataset(dataset_id: str, store: RegistryDep) -> DatasetManifest:
    return store.get(dataset_id)
