"""Catalogue and population used by the simulators (pure Python + NumPy, no Spark)."""
from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from t4a import config, tables


@dataclass(frozen=True)
class Persona:
    name: str
    mean_views: float
    p_cart: float
    p_purchase: float


@dataclass
class SimUser:
    user_id: str
    persona: Persona
    affinity: np.ndarray          # aligned with Catalog.categories, sums to 1
    sessions_per_day: float
    price_sensitivity: float


class Catalog:
    """Items per category with popularity-proportional sampling (real popularity from the lake)."""

    def __init__(self, items: pd.DataFrame, exponent: float = 1.0):
        items = items.dropna(subset=["parent_asin", "category"])
        self.categories = sorted(items["category"].unique())
        self._asins, self._cum, self._price = {}, {}, {}
        self.category_of, self.appeal = {}, {}
        for cat, g in items.groupby("category"):
            pop = g["popularity"].to_numpy(dtype=float)
            w = np.power(np.maximum(pop, 1.0), exponent)
            self._asins[cat] = g["parent_asin"].to_numpy()
            self._cum[cat] = np.cumsum(w)
            self._price[cat] = g["price"].to_numpy(dtype=float)
            top = math.log1p(pop.max())
            for asin, p in zip(g["parent_asin"], pop):
                self.category_of[asin] = cat
                self.appeal[asin] = math.log1p(p) / top if top > 0 else 0.0

    def sample(self, rng: np.random.Generator, category: str) -> tuple[str, float | None]:
        cum = self._cum[category]
        i = int(np.searchsorted(cum, rng.random() * cum[-1], side="right"))
        i = min(i, len(cum) - 1)
        price = self._price[category][i]
        return str(self._asins[category][i]), (None if np.isnan(price) else float(price))

    def top(self, category: str, n: int) -> list[str]:
        cum = self._cum[category]
        weights = np.diff(np.concatenate([[0.0], cum]))
        return [str(a) for a in self._asins[category][np.argsort(-weights)[:n]]]

    @classmethod
    def from_lake(cls) -> "Catalog":
        df = pd.read_parquet(tables.export_path("item_popularity"))
        return cls(df, config.load()["simulator"]["popularity_exponent"])


def personas() -> dict[str, Persona]:
    return {name: Persona(name, p["mean_views"], p["p_cart"], p["p_purchase"])
            for name, p in config.load()["population"]["personas"].items()}


def load_population(catalog: Catalog, path: str | None = None) -> list[SimUser]:
    df = pd.read_parquet(path or tables.export_path("simulated_users"))
    ps = personas()
    users = []
    for row in df.itertuples(index=False):
        aff = json.loads(row.category_affinity)
        vec = np.array([float(aff.get(c, 0.0)) for c in catalog.categories]) + 1e-9
        users.append(SimUser(row.sim_user_id, ps[row.persona], vec / vec.sum(),
                             float(row.sessions_per_day), float(row.price_sensitivity)))
    return users


def population_exists() -> bool:
    return Path(tables.export_path("simulated_users")).exists() and Path(tables.export_path("item_popularity")).exists()
