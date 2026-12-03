"""Secure local defaults. Auth is always required for pipeline metadata and execution."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    db_path: Path
    data_root: Path
    api_keys: dict[str, str]
    worker_lease_seconds: int = 30
    max_concurrent_per_team: int = 2
    namespace: str = "sentinel-local"
    lineage_url: str | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        key_json = os.environ.get("SENTINEL_API_KEYS_JSON", "")
        if not key_json:
            raise RuntimeError("Set SENTINEL_API_KEYS_JSON (mapping of API key -> authorized team)")
        keys = json.loads(key_json)
        if not isinstance(keys, dict) or not keys or any(not k or not v for k, v in keys.items()):
            raise RuntimeError("SENTINEL_API_KEYS_JSON must be nonempty object")
        return cls(
            db_path=Path(os.getenv("SENTINEL_DB_PATH", "./.sentinel/metadata.sqlite")).resolve(),
            data_root=Path(os.getenv("SENTINEL_DATA_ROOT", "./.sentinel/data")).resolve(),
            api_keys=keys,
            worker_lease_seconds=int(os.getenv("SENTINEL_LEASE_SECONDS", "30")),
            max_concurrent_per_team=int(os.getenv("SENTINEL_MAX_CONCURRENT_PER_TEAM", "2")),
            namespace=os.getenv("SENTINEL_NAMESPACE", "sentinel-local"),
            lineage_url=os.getenv("SENTINEL_LINEAGE_URL") or None,
        )
