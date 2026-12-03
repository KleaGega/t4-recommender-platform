"""Click-stream simulator: sessions of views, add-to-cart and purchases driven by real popularity.

Model
* Every simulated user starts sessions as a Poisson process with rate `sessions_per_day`
  (x --activity), modulated by an hourly profile (thinning).
* A session has Geometric(mean_views) views. The first category is drawn from the user's
  category affinity; with probability `same_category_prob` the next view stays in the
  category. Items are drawn proportional to real popularity ** exponent.
* Each view becomes an add-to-cart with the persona's p_cart, lowered for expensive items
  by the user's price sensitivity; carted items are bought at checkout with p_purchase.

Time
* Events carry their simulated event time. The simulator starts --backfill-hours in the past,
  runs --speedup times faster than real time and never emits an event before its event time,
  so it catches up with the present and then continues live (real time).
* --speedup 0 means "as fast as possible", --rate caps events per second (benchmarks).
"""
from __future__ import annotations

import heapq
import itertools
import time
import uuid
from datetime import datetime, timezone

import numpy as np

from t4a import config
from t4a.sim.model import Catalog, SimUser


class SessionSimulator:
    def __init__(self, catalog: Catalog, users: list[SimUser], seed: int = 7, run_id: str | None = None,
                 activity: float = 1.0):
        sc = config.load()["simulator"]
        self.catalog, self.users = catalog, users
        self.rng = np.random.default_rng(seed)
        self.run_id = run_id or uuid.uuid4().hex[:8]
        self.activity = activity
        self.same_category_prob = sc["same_category_prob"]
        self.mean_gap = sc["mean_gap_seconds"]
        profile = np.array(sc["hourly_profile"], dtype=float)
        self.profile = profile / profile.max()
        self.profile_mean = self.profile.mean()
        self._ids = itertools.count()

    # ------------------------------------------------------------ model

    def next_session_time(self, user: SimUser, now_s: float) -> float:
        """Thinned Poisson process: average rate = sessions_per_day * activity per day."""
        lam_max = user.sessions_per_day * self.activity / 86400.0 / self.profile_mean
        t = now_s
        while True:
            t += self.rng.exponential(1.0 / lam_max)
            hour = int((t // 3600) % 24)
            if self.rng.random() < self.profile[hour]:
                return t

    def _category(self, user: SimUser) -> str:
        return self.catalog.categories[int(self.rng.choice(len(user.affinity), p=user.affinity))]

    def _event(self, user: SimUser, session_id: str, asin: str, cat: str, etype: str, ts: float,
               price: float | None) -> dict:
        return {"schema_version": 1, "event_id": f"{self.run_id}-{next(self._ids)}", "session_id": session_id,
                "user_id": user.user_id, "parent_asin": asin, "category": cat, "event_type": etype,
                "event_ts_ms": int(ts * 1000), "produced_at_ms": None, "price": price, "channel": "organic",
                "variant": None, "request_id": None, "run_id": self.run_id}

    def session_events(self, user: SimUser, start_s: float) -> list[dict]:
        p = user.persona
        session_id = f"{self.run_id}-s{next(self._ids)}"
        n_views = int(self.rng.geometric(1.0 / max(p.mean_views, 1.0)))
        events, carted, t = [], [], start_s
        cat = self._category(user)
        for i in range(n_views):
            if i:
                t += self.rng.exponential(self.mean_gap)
                if self.rng.random() >= self.same_category_prob:
                    cat = self._category(user)
            asin, price = self.catalog.sample(self.rng, cat)
            events.append(self._event(user, session_id, asin, cat, "view", t, price))
            expensive = min(price if price is not None else 30.0, 200.0) / 200.0
            if self.rng.random() < p.p_cart * (1.0 - 0.5 * user.price_sensitivity * expensive):
                t += self.rng.exponential(self.mean_gap / 2)
                events.append(self._event(user, session_id, asin, cat, "add_to_cart", t, price))
                carted.append((asin, cat, price))
        if carted:
            t += self.rng.exponential(self.mean_gap * 2)   # checkout at the end of the session
            for asin, cat, price in carted:
                if self.rng.random() < p.p_purchase:
                    events.append(self._event(user, session_id, asin, cat, "purchase", t, price))
        return events

    # ------------------------------------------------------------ driver

    def run(self, emit, start_s: float, speedup: float = 60.0, duration_s: float | None = None,
            max_events: int | None = None, rate: float | None = None, clock=time.time, sleep=time.sleep,
            stats_every_s: float = 10.0) -> int:
        """Emits events in event-time order. `emit(event)` receives each event dict."""
        heap: list = []
        seq = itertools.count()
        for i, u in enumerate(self.users):
            heapq.heappush(heap, (self.next_session_time(u, start_s), next(seq), "S", i))
        wall0, emitted, last_stats = clock(), 0, clock()
        while heap:
            t, _, kind, payload = heapq.heappop(heap)
            target = wall0 + (t - start_s) / speedup if speedup > 0 else wall0
            target = max(target, t)                       # never emit before the event happened
            if rate:
                target = max(target, wall0 + emitted / rate)
            now = clock()
            if target > now:
                sleep(target - now)
            if kind == "S":
                user = self.users[payload]
                for ev in self.session_events(user, t):
                    heapq.heappush(heap, (ev["event_ts_ms"] / 1000.0, next(seq), "E", ev))
                heapq.heappush(heap, (self.next_session_time(user, t), next(seq), "S", payload))
                continue
            payload["produced_at_ms"] = int(clock() * 1000)
            emit(payload)
            emitted += 1
            if clock() - last_stats >= stats_every_s:
                last_stats = clock()
                lag = last_stats - t
                print(f"[simulator] events={emitted:,} sim_time={datetime.fromtimestamp(t, timezone.utc):%Y-%m-%d %H:%M}"
                      f" lag_behind_now={lag / 3600:.2f}h rate={emitted / max(last_stats - wall0, 1e-9):.0f}/s", flush=True)
            if (max_events and emitted >= max_events) or (duration_s and clock() - wall0 >= duration_s):
                break
        return emitted


def main(args) -> None:
    from t4a.sim.kafka_io import Emitter, wait_for_kafka
    from t4a.sim.model import Catalog, load_population, population_exists

    while not population_exists():
        print("[simulator] waiting for lake/exports (run the batch pipeline: python -m t4a batch)", flush=True)
        time.sleep(30)
    catalog = Catalog.from_lake()
    users = load_population(catalog)
    wait_for_kafka()
    sim = SessionSimulator(catalog, users, seed=args.seed, run_id=args.run_id, activity=args.activity)
    topic = config.load()["kafka"]["topics"]["clicks"]
    out = Emitter()
    start = time.time() - args.backfill_hours * 3600
    print(f"[simulator] run_id={sim.run_id} users={len(users):,} items={len(catalog.category_of):,} "
          f"categories={catalog.categories} speedup={args.speedup} activity={args.activity}", flush=True)
    t0 = time.time()
    n = sim.run(lambda ev: out.emit(topic, ev["user_id"], ev), start, args.speedup, args.duration,
                args.max_events, args.rate)
    out.flush()
    secs = time.time() - t0
    print(f"[simulator] done: {n:,} events in {secs:.1f}s ({n / max(secs, 1e-9):.0f}/s), "
          f"delivered={out.delivered:,} failed={out.failed:,}", flush=True)
