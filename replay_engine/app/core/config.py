from __future__ import annotations

import os
import tomllib
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Settings(BaseModel):
    """Runtime settings loaded without reading dotenv files."""

    model_config = ConfigDict(frozen=True)

    raw_data_dir: Path = Path("data/raw")
    normalized_data_dir: Path = Path("data/normalized")
    manifest_dir: Path = Path("data/manifests")
    quarantine_dir: Path = Path("data/quarantine")
    default_timezone: str = "Asia/Kolkata"
    queue_capacity: int = Field(default=256, ge=1, le=100_000)
    api_host: str = "127.0.0.1"
    api_port: int = Field(default=8000, ge=1, le=65535)
    max_concurrent_replays: int = Field(default=16, ge=1, le=1_000)
    max_request_bytes: int = Field(default=1_048_576, ge=1024, le=10_485_760)

    @field_validator(
        "raw_data_dir", "normalized_data_dir", "manifest_dir", "quarantine_dir", mode="before"
    )
    @classmethod
    def expand_path(cls, value: object) -> Path:
        return Path(str(value)).expanduser()

    def resolved(self, base: Path | None = None) -> Settings:
        root = (base or Path.cwd()).resolve()
        updates: dict[str, Path] = {}
        for name in ("raw_data_dir", "normalized_data_dir", "manifest_dir", "quarantine_dir"):
            path = getattr(self, name)
            updates[name] = (root / path).resolve() if not path.is_absolute() else path.resolve()
        return self.model_copy(update=updates)

    def create_directories(self) -> None:
        for path in (
            self.raw_data_dir,
            self.normalized_data_dir,
            self.manifest_dir,
            self.quarantine_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)


_ENV_PREFIX = "STOCKPILOT_REPLAY_"


def load_settings(config_file: Path | None = None) -> Settings:
    values: dict[str, Any] = {}
    if config_file is not None:
        resolved = config_file.expanduser().resolve()
        with resolved.open("rb") as handle:
            document = tomllib.load(handle)
        values.update(document.get("replay_engine", document))

    for field_name in Settings.model_fields:
        env_name = f"{_ENV_PREFIX}{field_name.upper()}"
        if env_name in os.environ:
            values[field_name] = os.environ[env_name]
    return Settings.model_validate(values).resolved()
