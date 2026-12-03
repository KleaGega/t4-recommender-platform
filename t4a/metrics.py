"""Every job run is measured: duration, rows in/out and job-specific numbers.

Records are appended to benchmarks/results/job_runs.jsonl, which is the evidence base for
the progress report and the technical report.
"""
from __future__ import annotations

import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from t4a import config


def results_dir() -> Path:
    p = Path(config.path("results"))
    p.mkdir(parents=True, exist_ok=True)
    return p


def append(record: dict, file: str = "job_runs.jsonl") -> None:
    with open(results_dir() / file, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, default=str) + "\n")


@contextmanager
def track(job: str, **meta):
    record = {"job": job, "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **meta}
    t0 = time.perf_counter()
    try:
        yield record
        record["status"] = "ok"
    except Exception as exc:
        record["status"] = f"failed: {type(exc).__name__}: {exc}"[:500]
        raise
    finally:
        record["seconds"] = round(time.perf_counter() - t0, 2)
        append(record)
        shown = {k: v for k, v in record.items() if k not in ("started_at",)}
        print(f"[metrics] {json.dumps(shown, default=str)}", flush=True)
