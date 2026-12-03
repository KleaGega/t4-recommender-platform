"""Loads conf/pipeline.yaml once and applies environment overrides."""
from __future__ import annotations

import os
import re
from functools import lru_cache
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


@lru_cache(maxsize=1)
def load() -> dict:
    path = Path(os.environ.get("T4A_CONFIG", ROOT / "conf" / "pipeline.yaml"))
    cfg = yaml.safe_load(path.read_text(encoding="utf-8"))

    for key, env in (("raw", "T4A_RAW"), ("lake", "T4A_LAKE"), ("results", "T4A_RESULTS"),
                     ("handover", "T4A_HANDOVER")):
        if os.environ.get(env):
            cfg["paths"][key] = os.environ[env]
    for key, value in cfg["paths"].items():
        p = Path(value)
        cfg["paths"][key] = str(p if p.is_absolute() else ROOT / p)

    if os.environ.get("T4A_CATEGORIES"):
        cfg["categories"] = [c.strip() for c in os.environ["T4A_CATEGORIES"].split(",") if c.strip()]
    if os.environ.get("KAFKA_BOOTSTRAP"):
        cfg["kafka"]["bootstrap"] = os.environ["KAFKA_BOOTSTRAP"]
    return cfg


def reset() -> None:
    """Forget the cached configuration (used by tests that change environment variables)."""
    load.cache_clear()


def path(key: str) -> str:
    return load()["paths"][key]


def layout(table: str) -> dict:
    return load().get("layout", {}).get(table, {})


def category_column(category: str) -> str:
    """Column-safe name of a category, e.g. 'All_Beauty' -> 'all_beauty'."""
    return re.sub(r"[^0-9a-z]+", "_", category.lower()).strip("_")
