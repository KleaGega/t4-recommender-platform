"""How simulated users react to served recommendations (closes the loop for T4-C's A/B test).

T4-C publishes every served recommendation list on Kafka `rec_impressions`
(contract: contracts/kafka_rec_impressions.yaml). For each item at position k the simulated
user clicks with probability

    base_ctr * 1/log2(k + 2) * (floor + (1 - floor) * affinity[category]) * (0.5 + appeal)

where affinity is the user's category affinity and appeal is the item's log-popularity
within its category (0..1). A click may lead to add-to-cart and purchase with the persona's
funnel probabilities. Clicks are written to `clicks` with channel=rec, the variant and the
request_id, so T4-C can compute click-through rate per variant from silver.events.

`stub` mode publishes impressions itself (variant A: popular items, B: items from the user's
favourite category), so the loop can be demonstrated before T4-C's service exists.
"""
from __future__ import annotations

import json
import math
import time
import uuid

import numpy as np

from t4a import config
from t4a.sim.model import Catalog, SimUser, load_population, personas


class FeedbackModel:
    def __init__(self, catalog: Catalog, users: list[SimUser], seed: int = 11):
        fc = config.load()["simulator"]["feedback"]
        self.catalog, self.base_ctr, self.floor = catalog, fc["base_ctr"], fc["affinity_floor"]
        self.users = {u.user_id: u for u in users}
        self.rng = np.random.default_rng(seed)
        self.default_persona = personas()["regular"]
        self._ids = 0

    def click_probability(self, user: SimUser | None, asin: str, position: int) -> float:
        cat = self.catalog.category_of.get(asin)
        if cat is None:
            return 0.0                                   # unknown item: never clicked
        k = len(self.catalog.categories)
        aff = user.affinity[self.catalog.categories.index(cat)] if user else 1.0 / k
        p = (self.base_ctr / math.log2(position + 2) * (self.floor + (1 - self.floor) * aff)
             * (0.5 + self.catalog.appeal.get(asin, 0.0)))
        return min(p, 0.9)

    def react(self, impression: dict, run_id: str) -> list[dict]:
        user = self.users.get(impression["user_id"])
        persona = user.persona if user else self.default_persona
        t = impression.get("served_at_ms") or int(time.time() * 1000)
        events = []
        for pos, item in enumerate(impression.get("items", [])):
            asin = item["parent_asin"] if isinstance(item, dict) else item
            if self.rng.random() >= self.click_probability(user, asin, pos):
                continue
            t += int(self.rng.exponential(4000))
            chain = ["rec_click"]
            if self.rng.random() < min(persona.p_cart * 2, 0.9):
                chain.append("add_to_cart")
                if self.rng.random() < persona.p_purchase:
                    chain.append("purchase")
            for etype in chain:
                self._ids += 1
                events.append({
                    "schema_version": 1, "event_id": f"{run_id}-fb{self._ids}",
                    "session_id": f"rec-{impression.get('request_id')}", "user_id": impression["user_id"],
                    "parent_asin": asin, "category": self.catalog.category_of[asin], "event_type": etype,
                    "event_ts_ms": t, "produced_at_ms": None, "price": None, "channel": "rec",
                    "variant": impression.get("variant"), "request_id": impression.get("request_id"),
                    "run_id": run_id})
                t += int(self.rng.exponential(8000))
        return events


def _load():
    from t4a.sim.model import population_exists

    while not population_exists():
        print("[feedback] waiting for lake/exports (run the batch pipeline)", flush=True)
        time.sleep(30)
    catalog = Catalog.from_lake()
    return catalog, load_population(catalog)


def main(args) -> None:
    from t4a.sim.kafka_io import Emitter, consumer, wait_for_kafka

    catalog, users = _load()
    wait_for_kafka()
    topics = config.load()["kafka"]["topics"]
    model, out, run_id = FeedbackModel(catalog, users), Emitter(), args.run_id or uuid.uuid4().hex[:8]
    c = consumer("t4a-feedback", [topics["rec_impressions"]], from_beginning=True)
    print(f"[feedback] listening on {topics['rec_impressions']} (run_id={run_id})", flush=True)
    n_imp = n_ev = 0
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            try:
                impression = json.loads(msg.value())
            except ValueError:
                continue
            for ev in model.react(impression, run_id):
                ev["produced_at_ms"] = int(time.time() * 1000)
                out.emit(topics["clicks"], ev["user_id"], ev)
                n_ev += 1
            n_imp += 1
            if n_imp % 500 == 0:
                print(f"[feedback] impressions={n_imp:,} feedback_events={n_ev:,}", flush=True)
    finally:
        out.flush()
        c.close()


def stub_main(args) -> None:
    """Publishes impressions for random simulated users: A = most popular, B = favourite category."""
    from t4a.sim.kafka_io import Emitter, wait_for_kafka

    catalog, users = _load()
    wait_for_kafka()
    topic = config.load()["kafka"]["topics"]["rec_impressions"]
    rng, out = np.random.default_rng(args.seed), Emitter()
    popular = sorted(catalog.category_of, key=lambda a: -catalog.appeal[a])[: args.k]
    for i in range(args.n):
        u = users[int(rng.integers(len(users)))]
        variant = "A" if int(rng.integers(2)) == 0 else "B"
        if variant == "A":
            items = popular
        else:
            items = catalog.top(catalog.categories[int(np.argmax(u.affinity))], args.k)
        out.emit(topic, u.user_id, {"request_id": uuid.uuid4().hex, "user_id": u.user_id, "variant": variant,
                                    "model_version": f"stub-{variant}", "items": items,
                                    "served_at_ms": int(time.time() * 1000)})
        if args.rate:
            time.sleep(1.0 / args.rate)
    out.flush()
    print(f"[feedback-stub] published {args.n:,} impressions to {topic}")
