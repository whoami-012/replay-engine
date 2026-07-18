from __future__ import annotations

import json
import re
from pathlib import Path

from replay_engine.app.core.errors import NotFoundError
from replay_engine.app.models.dataset import DatasetCandidate, DatasetManifest

_ID_PATTERN = re.compile(r"^[a-f0-9]{24}$")


class DatasetRegistry:
    def __init__(self, manifest_dir: Path) -> None:
        self.manifest_dir = manifest_dir.resolve()
        self._manifests: dict[str, DatasetManifest] = {}
        self._candidates: dict[str, DatasetCandidate] = {}

    def load(self) -> None:
        self._manifests.clear()
        if not self.manifest_dir.exists():
            return
        for path in sorted(self.manifest_dir.glob("*.json")):
            if not _ID_PATTERN.fullmatch(path.stem):
                continue
            with path.open(encoding="utf-8") as handle:
                manifest = DatasetManifest.model_validate(json.load(handle))
            self._manifests[manifest.dataset_id] = manifest

    def register_candidates(self, candidates: list[DatasetCandidate]) -> None:
        self._candidates = {
            str(candidate.source_file.resolve()): candidate for candidate in candidates
        }

    def candidates(self) -> list[DatasetCandidate]:
        return list(self._candidates.values())

    def add(self, manifest: DatasetManifest) -> None:
        self._manifests[manifest.dataset_id] = manifest

    def list(self) -> list[DatasetManifest]:
        return sorted(self._manifests.values(), key=lambda item: item.dataset_id)

    def get(self, dataset_id: str) -> DatasetManifest:
        if not _ID_PATTERN.fullmatch(dataset_id):
            raise NotFoundError("Dataset not found")
        try:
            return self._manifests[dataset_id]
        except KeyError as exc:
            raise NotFoundError("Dataset not found") from exc
