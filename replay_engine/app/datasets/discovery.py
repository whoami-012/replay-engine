from __future__ import annotations

from pathlib import Path

from replay_engine.app.core.errors import PathSecurityError
from replay_engine.app.datasets.schema_detection import detect_schema
from replay_engine.app.models.dataset import DatasetCandidate


def ensure_within(path: Path, root: Path) -> Path:
    resolved_path = path.expanduser().resolve()
    resolved_root = root.expanduser().resolve()
    if resolved_path != resolved_root and resolved_root not in resolved_path.parents:
        raise PathSecurityError("Requested path is outside the configured dataset directory")
    return resolved_path


class DatasetDiscovery:
    def __init__(self, raw_root: Path, timezone: str) -> None:
        self.raw_root = raw_root.resolve()
        self.timezone = timezone

    def scan(self, directory: Path | None = None) -> list[DatasetCandidate]:
        root = ensure_within(directory or self.raw_root, self.raw_root)
        if not root.exists() or not root.is_dir():
            raise PathSecurityError("Dataset scan path is not a readable directory")
        candidates: list[DatasetCandidate] = []
        for path in sorted(root.rglob("*"), key=lambda item: item.as_posix().casefold()):
            if path.is_symlink():
                continue
            if path.is_file() and path.suffix.lower() == ".csv":
                candidates.append(detect_schema(path.resolve(), self.timezone))
        return candidates
