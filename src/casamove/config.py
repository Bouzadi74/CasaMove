from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml


DEFAULT_CONFIG = Path("config/casamove.yaml")


def load_config(path: str | Path | None = None) -> dict[str, Any]:
    """Load project settings and apply the small set of supported env overrides."""
    config_path = Path(path or os.getenv("CASAMOVE_CONFIG", DEFAULT_CONFIG))
    if not config_path.is_file():
        raise FileNotFoundError(f"CasaMove configuration not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as stream:
        config = yaml.safe_load(stream)

    if not isinstance(config, dict):
        raise ValueError(f"CasaMove configuration must be a YAML mapping: {config_path}")

    data_root = os.getenv("CASAMOVE_DATA_ROOT")
    if data_root:
        paths = config.setdefault("paths", {})
        paths["data_root"] = data_root
        for zone in ("raw", "bronze", "silver", "gold", "features", "checkpoints"):
            paths[zone] = str(Path(data_root) / zone)

    bootstrap_servers = os.getenv("CASAMOVE_KAFKA_BOOTSTRAP_SERVERS")
    if bootstrap_servers:
        config.setdefault("streaming", {})["kafka_bootstrap_servers"] = bootstrap_servers

    cassandra_host = os.getenv("CASAMOVE_CASSANDRA_HOST")
    if cassandra_host:
        config.setdefault("serving", {})["cassandra_host"] = cassandra_host

    return config

