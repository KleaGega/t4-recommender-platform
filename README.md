# T4-A · A Reviews Lakehouse

**Click-stream simulation, review replay and point-in-time correct feature tables**
Big Data and Cloud Computing, Topic 4 (Recommender system at scale), sub-topic A (build the data platform).

T4-A is the data foundation of the topic: **T4-B** trains its recommendation models only from
our gold tables; **T4-C** serves recommendations to our simulated users and measures the A/B
test on our click-stream.

```
 Amazon Reviews 2023 (jsonl.gz)                       Kafka (KRaft)
   │ download (re-chunked, resumable)        ┌──────────── clicks ◄──── session simulator (real popularity,
   ▼                                         │                    ◄──── feedback simulator ◄── rec_impressions (T4-C)
 bronze.reviews / bronze.items               │   ┌──────── reviews ◄─── review replay (time.stream_start →)
   │                                         ▼   ▼
   │                 Spark Structured Streaming: bronze.clicks, bronze.reviews_stream (+ bronze._commits)
   │                                   │          └──► gold.trending_items / gold.trending_latest (sliding windows)
   ▼                                   ▼
 silver.items · silver.reviews · silver.events      9 + 8 + 5 quality rules → silver.quality_log, silver.quarantine
   ▼
 gold.interactions (+ stable id maps) · gold.items
   ▼
 gold.user_features · gold.item_features            event-time snapshots
   ▼
 gold.training_set  ──► T4-B                        as-of join (event time) + Delta time travel (system time)
 gold.simulated_users ──► T4-C                      + Parquet exports for the simulators
```

## Quick start (one command)

Requirements: Docker Desktop (≥ 6 GB RAM for Docker), nothing else.

```powershell
.\t4a.ps1 demo          # Windows PowerShell
make demo               # Linux / macOS
```

`demo` = start Kafka + workbench → generate synthetic data → run the batch pipeline → start the
streaming app, the click simulator, the review replay and the feedback simulator.

| URL | What |
|---|---|
| http://localhost:8080 | Kafka UI (topics `clicks`, `reviews`, `rec_impressions`) |
| http://localhost:4040 | Spark UI of the workbench (batch jobs) |
| http://localhost:4041 | Spark UI of the streaming app |

### With the real data

```powershell
.\t4a.ps1 download      # Amazon Reviews 2023 for the categories in conf/pipeline.yaml
.\t4a.ps1 batch         # bronze → silver → gold → features → OPTIMIZE → training set → population → replay
.\t4a.ps1 stream        # streaming app + simulators
.\t4a.ps1 validate      # gold tables vs. contracts/*.yaml
.\t4a.ps1 sample        # 5 % user sample for T4-B / T4-C (data/handover/*.zip)
.\t4a.ps1 handover      # full export
```

Any single job: `.\t4a.ps1 t4a <command>` or `docker compose exec workbench python -m t4a <command>`
(`python -m t4a -h` lists all commands).

## Data

Amazon Reviews 2023 (Hou et al., 2024, McAuley Lab, UCSD), categories in `conf/pipeline.yaml`
(default `All_Beauty`, `Video_Games`, `Musical_Instruments`: ≈ 8 M reviews). Reviews before
`time.stream_start` (2023-07-01) are ingested in batch; later reviews arrive through Kafka.
Synthetic data with the same format (`python -m t4a synthetic`) is used by the tests and as the
stand-in for T4-B/T4-C before the real data is delivered. Raw data is never committed.

## Design decisions (each one is measured)

| Decision | Why | Evidence |
|---|---|---|
| Re-chunk raw `.jsonl.gz` into 500k-line parts | gzip is not splittable: one file = one Spark task | `job_runs.jsonl` (bronze_batch seconds) |
| Medallion bronze/silver/gold on Delta Lake | ACID MERGE, time travel, schema enforcement | — |
| Silver flows read bronze as a Delta stream (`availableNow`) | incremental + exactly-once with checkpoints; same code for batch and continuous | `tests/test_pipeline_e2e.py::test_rerun_is_idempotent` |
| `review_id = sha256(user\|item\|ts)`, MERGE on keys | replays and re-ingestion never duplicate | quality rule `z_unique_review_id` |
| Declarative rules, quarantine instead of silent drop | share of rows failing each rule is always known | `silver.quality_log` |
| Bronze stream via `foreachBatch` + `txnAppId/txnVersion` + `_commits` | idempotent appends; exact end-to-end latency per event | `bench-ingest` |
| Event-time feature snapshots + as-of join (union + window) | no leakage, no range-join explosion | `tests/test_point_in_time.py` |
| Delta time travel for the training set (pinned versions + manifest) | late data cannot change a built set; exact rebuilds | `test_time_travel_rebuild_is_reproducible` |
| `meta_average_rating` renamed and excluded from features | it is a 2023 crawl snapshot → future leakage | contract `gold_items.yaml` |
| Append-only integer id maps | ALS ids stay stable across rebuilds | contract `gold_interactions.yaml` |
| Partition `gold.interactions` by `category`, Z-order by `user_id` | chosen from 5 measured layouts | `bench-layout` |
| Simulated users = sampled real users | T4-B models can score them; affinity from real history | `gold.simulated_users` |
| Lake in a Docker volume | Windows/macOS bind mounts are slow for many small files | `LAKE_DIR=./lake` to switch |

## Measurements

All jobs append to `benchmarks/results/job_runs.jsonl` (duration, rows, files before/after).

```powershell
.\t4a.ps1 t4a bench-layout                          # 5 layouts × 5 queries (median of 5 runs)
.\t4a.ps1 stream; .\t4a.ps1 t4a bench-ingest --rates 500,2000,5000,0 --duration 60
```

* `bench-layout` → `layout_*.md`: query time and files read for unpartitioned/small files,
  compacted, partitioned by month (over-partitioning), by category, by category + Z-order.
* `bench-ingest` → `ingest_*.md`: producer rate, end-to-end throughput, p50/p95/p99 latency
  (produced → committed in Delta), lost and duplicate events per target rate.
* `optimize` records files and MB before/after for every table.
* `training_set_manifest.json`: rows and cold-start share per split + pinned source versions.

## Point-in-time correctness

`gold.user_features` / `gold.item_features` hold one row per key and active day with cumulative
aggregates over all events up to and including that day. A label on day *D* gets the latest
snapshot with `feature_date < D` (strictly: the snapshot of *D* may contain the label itself).
The tests prove (1) the as-of join equals brute force, (2) no snapshot from the label day or later
is used, (3) every feature equals a recomputation from strictly earlier events, (4) a naive
"latest snapshot" join *does* leak, (5) a rebuild with the manifest's Delta versions is identical
after late data arrived, while a rebuild on the latest versions changes.

## Interfaces (contracts/)

| Contract | Consumer | |
|---|---|---|
| `gold.interactions`, `gold.items`, `gold.user_features`, `gold.item_features` | T4-B, T4-C | training data, item text, online profiles |
| `gold.training_set` | T4-B | point-in-time features, time-based split |
| `gold.simulated_users`, `silver.events` | T4-C | A/B population, CTR per variant |
| `gold.trending_latest` | T4-C | streaming top-N per category (fallback / candidates) |
| Kafka `clicks`, `reviews` | T4-A, T4-C | JSON events |
| Kafka `rec_impressions` (proposal) | T4-A ← T4-C | served lists → simulated clicks (closes the A/B loop) |

`python -m t4a validate` checks types, non-null columns and primary keys of every Delta contract.
A contract changes only through a pull request approved by both groups.

## Operations

* Logs: `.\t4a.ps1 logs`. Streaming state: Spark UI :4041, Kafka lag: Kafka UI :8080.
* The streaming app restarts automatically (`restart: unless-stopped`) and resumes from its
  checkpoints in `lake/_checkpoints`; bronze appends are idempotent.
* Simulator knobs: `SIM_SPEEDUP`, `REPLAY_SPEEDUP` in `.env`; `--activity` (sessions × factor),
  `--backfill-hours`. The simulator never emits an event before its event time, so it catches up
  with the present and then runs in real time.
* Without T4-C: `.\t4a.ps1 t4a feedback-stub --n 2000` publishes stub impressions (A = popular,
  B = favourite category) and the feedback simulator answers them.
* Reset everything: `.\t4a.ps1 clean` (deletes the Kafka and lake volumes).

## Tests

`.\t4a.ps1 test` — quality rules, as-of join, leakage, time travel, simulator funnel and pacing,
and an end-to-end run on synthetic data that validates every contract.

## Repository layout

```
conf/pipeline.yaml   all parameters (categories, time split, layout, simulator)
contracts/           data contracts (YAML) with T4-B and T4-C
t4a/jobs/            bronze, silver, gold, features, training_set, population, replay_prep,
                     streaming, maintenance, handover
t4a/sim/             session simulator, review replay, feedback simulator
t4a/data/            download, synthetic data
t4a/quality.py       rule engine · t4a/pit.py as-of join · t4a/contracts.py validator
benchmarks/          bench_layout.py, bench_ingest.py, results/
tests/               pytest suite
reports/             progress report and technical report
```

## References

Armbrust et al. (2020) Delta Lake, PVLDB 13(12) · Zaharia et al. (2016) Apache Spark, CACM 59(11) ·
Kreps et al. (2011) Kafka, NetDB · Hou et al. (2024) Amazon Reviews 2023, arXiv:2403.03952 ·
Kleppmann & Riccomini (2026) Designing Data-Intensive Applications, 2nd ed. · Sculley et al. (2015)
Hidden technical debt in ML systems, NeurIPS.
