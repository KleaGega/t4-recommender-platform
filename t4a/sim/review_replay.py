"""Replays real reviews (from time.stream_start on) into Kafka in timestamp order.

The gap between two reviews is divided by --speedup (0 = as fast as possible), so the
stream has the real burstiness of the data set. Each message is the raw review JSON plus
`category`, `produced_at_ms` and `run_id`.
"""
from __future__ import annotations

import glob
import time
import uuid

import pyarrow.parquet as pq

from t4a import config, tables


def iter_reviews(path: str, batch_size: int = 20000):
    for f in sorted(glob.glob(f"{path}/*.parquet")):   # files are range-partitioned by timestamp
        for batch in pq.ParquetFile(f).iter_batches(batch_size=batch_size):
            yield from batch.to_pylist()


def replay(records, emit, speedup: float, rate: float | None = None, max_events: int | None = None,
           duration_s: float | None = None, run_id: str = "replay", clock=time.time, sleep=time.sleep) -> int:
    wall0, t0, n = clock(), None, 0
    last = wall0
    for rec in records:
        ts = rec["timestamp"] / 1000.0
        t0 = ts if t0 is None else t0
        target = wall0 + (ts - t0) / speedup if speedup > 0 else wall0
        if rate:
            target = max(target, wall0 + n / rate)
        now = clock()
        if target > now:
            sleep(target - now)
        rec["produced_at_ms"] = int(clock() * 1000)
        rec["run_id"] = run_id
        emit(rec)
        n += 1
        if clock() - last >= 10:
            last = clock()
            print(f"[replay] reviews={n:,} at {time.strftime('%Y-%m-%d %H:%M', time.gmtime(ts))} "
                  f"rate={n / max(last - wall0, 1e-9):.0f}/s", flush=True)
        if (max_events and n >= max_events) or (duration_s and clock() - wall0 >= duration_s):
            break
    return n


def main(args) -> None:
    from t4a.sim.kafka_io import Emitter, wait_for_kafka

    path = tables.export_path("replay")
    while not glob.glob(f"{path}/*.parquet"):
        print("[replay] waiting for lake/exports/replay (run: python -m t4a replay-prep)", flush=True)
        time.sleep(30)
    wait_for_kafka()
    topic = config.load()["kafka"]["topics"]["reviews"]
    out = Emitter()
    run_id = args.run_id or uuid.uuid4().hex[:8]
    t0 = time.time()
    n = replay(iter_reviews(path), lambda r: out.emit(topic, r.get("user_id"), r), args.speedup, args.rate,
               args.max_events, args.duration, run_id)
    out.flush()
    secs = time.time() - t0
    print(f"[replay] done: {n:,} reviews in {secs:.1f}s ({n / max(secs, 1e-9):.0f}/s), "
          f"delivered={out.delivered:,} failed={out.failed:,}", flush=True)
