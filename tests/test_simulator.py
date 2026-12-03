"""Simulator logic without Kafka: funnel consistency, event-time order, pacing, feedback."""
from collections import defaultdict

import numpy as np
import pandas as pd
import pytest

from t4a.sim.feedback import FeedbackModel
from t4a.sim.model import Catalog, Persona, SimUser
from t4a.sim.review_replay import replay
from t4a.sim.session_simulator import SessionSimulator


@pytest.fixture
def catalog(lake):
    items = pd.DataFrame({"parent_asin": [f"a{i}" for i in range(20)] + [f"b{i}" for i in range(20)],
                          "category": ["Cat_A"] * 20 + ["Cat_B"] * 20,
                          "popularity": list(range(100, 0, -5)) * 2,
                          "price": [10.0, None] * 20})
    return Catalog(items)


@pytest.fixture
def users():
    buyer = Persona("buyer", 4, 0.5, 0.8)
    return [SimUser(f"u{i}", buyer, np.array([0.9, 0.1]) if i % 2 else np.array([0.1, 0.9]), 3.0, 0.5)
            for i in range(30)]


class FakeClock:
    def __init__(self, t):
        self.t = t

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


def test_funnel_is_consistent_per_session(catalog, users):
    sim = SessionSimulator(catalog, users, seed=1)
    sessions = defaultdict(lambda: defaultdict(set))
    for u in users:
        for _ in range(20):
            for ev in sim.session_events(u, 1_700_000_000.0):
                sessions[ev["session_id"]][ev["event_type"]].add(ev["parent_asin"])
                assert ev["category"] == catalog.category_of[ev["parent_asin"]]
    for s in sessions.values():
        assert s["add_to_cart"] <= s["view"]
        assert s["purchase"] <= s["add_to_cart"]
    assert sum(len(s["purchase"]) for s in sessions.values()) > 0


def test_run_emits_in_event_time_order_and_never_before_event_time(catalog, users):
    start = 1_700_000_000.0
    clock = FakeClock(start + 3 * 86400)            # three days of backlog
    sim = SessionSimulator(catalog, users, seed=2, activity=5)
    out = []
    n = sim.run(out.append, start, speedup=600, max_events=2000, clock=clock, sleep=clock.sleep)
    assert n == len(out) == 2000
    ts = [e["event_ts_ms"] for e in out]
    assert ts == sorted(ts)
    assert all(e["produced_at_ms"] >= e["event_ts_ms"] for e in out)
    assert len({e["event_id"] for e in out}) == n


def test_affinity_drives_categories(catalog, users):
    sim = SessionSimulator(catalog, users, seed=3)
    counts = defaultdict(lambda: defaultdict(int))
    for u in users[:2]:
        for _ in range(200):
            for ev in sim.session_events(u, 0.0):
                counts[u.user_id][ev["category"]] += 1
    assert counts["u1"]["Cat_A"] > counts["u1"]["Cat_B"]      # u1 prefers Cat_A (0.9)
    assert counts["u0"]["Cat_B"] > counts["u0"]["Cat_A"]


def test_replay_respects_speedup(lake):
    clock = FakeClock(1000.0)
    recs = [{"timestamp": 1_600_000_000_000 + i * 3_600_000, "user_id": "u"} for i in range(5)]   # hourly
    sent = []
    replay(iter(recs), lambda r: sent.append((clock(), r)), speedup=3600, clock=clock, sleep=clock.sleep)
    gaps = [b[0] - a[0] for a, b in zip(sent, sent[1:])]
    assert all(abs(g - 1.0) < 1e-6 for g in gaps)               # one hour of data per second


def test_personalised_recommendations_get_more_clicks(catalog, users):
    model = FeedbackModel(catalog, users, seed=5)
    u = users[1]                                                 # likes Cat_A
    p_match = sum(model.click_probability(u, f"a{i}", i) for i in range(10))
    p_other = sum(model.click_probability(u, f"b{i}", i) for i in range(10))
    assert p_match > 2 * p_other
    events = model.react({"user_id": u.user_id, "variant": "B", "request_id": "r1", "served_at_ms": 1,
                          "items": [f"a{i}" for i in range(10)]} , "t")
    assert all(e["channel"] == "rec" and e["variant"] == "B" for e in events)
