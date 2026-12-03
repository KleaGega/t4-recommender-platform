# T4-A Progress Report — A Reviews Lakehouse
Group: Kejsi Asllani, Klea Gega · Topic 4 (Recommender system at scale) · 9 December 2026

> DRAFT generated from the measurements of 3 December 2026 (synthetic data with the Amazon
> Reviews 2023 format). Replace <...>, add evidence links (commits / PRs) and update the
> numbers after the run on the real data. Max. 2 pages.

## 1. Status: AMBER (recoverable)
The whole T4-A platform runs with one command (`.\t4a.ps1 demo` / `make demo`): Kafka, a
click-stream simulator driven by item popularity, a review replay, Spark Structured Streaming
into bronze Delta tables, silver tables with 22 quality rules, gold interaction and feature tables
and a point-in-time correct training set; 17 automated tests pass. The status is amber because
the full Amazon Reviews 2023 categories are not yet ingested (slow home connection, ~31 kB/s
from the UCSD server): all numbers below come from synthetic data with the same format
(905k raw reviews, 3 categories). The run on the real data is the next step.

## 2. Planned versus done
| Planned task (brief) | Status | Evidence |
|---|---|---|
| Session simulator (views, add-to-cart, purchases) driven by real popularity | Done | `t4a/sim/session_simulator.py`, <commit> |
| Review replay by timestamp into Kafka | Done | `t4a/sim/review_replay.py`, <commit> |
| Streaming aggregates of trending items (1 h window, 5 min slide, watermark) | Done | `gold.trending_items`, `gold.trending_latest` |
| Bronze / silver / gold tables, data quality checks | Done (synthetic), real data pending | `silver.quality_log`, `silver.quarantine` |
| User, item and interaction feature tables | Done | `gold.user_features`, `gold.item_features`, `gold.interactions` |
| Point-in-time training set with Delta time travel + no-leakage test | Done | `tests/test_point_in_time.py` (5 tests) |
| Data contracts with T4-B / T4-C | v1 written, review by T4-B/T4-C pending | `contracts/` (11 files) |
| Ingest full real categories (≈ 8 M reviews) | Open | — |

## 3. Results and measurements (synthetic data, laptop, Docker 7 GB / 12 cores)
* **Batch pipeline** (bronze → silver → gold → features → OPTIMIZE → training set): 905,000
  raw review lines → 798,692 clean interactions, 48,682 users, 16,584 items in **212 s**.
* **Data quality:** 9,026 rows quarantined; share failing per rule: user_id missing 0.50 %,
  duplicates 0.51 %, rating out of range 0.39 %, empty content 0.31 %, implausible timestamp
  0.22 %, unparseable JSON 0.10 %; item not in catalogue (warning) 0.30 %.
* **Training set:** train 593,229 / val 80,370 / test 85,761 rows; cold-start users 5.7 % (train).
* **Layout (improvement, before → after)**, gold.interactions, median of 5 runs:

  | Query | 400 small files | partition(category) + Z-order(user_id) |
  |---|---|---|
  | user history | 2.43 s | 1.37 s (−44 %) |
  | one month by category | 0.91 s | 0.27 s (−71 %) |
  | top items of a category, 90 days | 0.72 s | 0.31 s (−57 %) |
  | files / write time | 400 / 26.8 s | 3 / 10.1 s |

  Partitioning by month (162 files) was slower on user queries: rejected (over-partitioning).
* **Streaming ingestion** (Kafka → bronze Delta, trigger 10 s), 0 events lost, 0 duplicates:

  | Target rate | Events | End-to-end throughput | Latency p50 / p95 |
  |---|---|---|---|
  | 500/s | 15,000 | 358/s | 26.9 s / 40.4 s |
  | 2,000/s | 60,000 | 1,261/s | 8.3 s / 18.5 s |
  | max (9,073/s produced) | 297,849 | 5,877/s | 13.3 s / 18.8 s |

* **A/B loop:** 1,000 stub impressions → 247 feedback events; personalised list (B) clicked in
  101 impressions vs. 83 for the popularity list (A).
* Cloud credit used: 0 (everything runs locally in Docker).

## 4. Integration
* Delivered: contracts v1 for `gold.interactions`, `gold.items`, `gold.user_features`,
  `gold.item_features`, `gold.training_set` (T4-B) and `gold.simulated_users`, `silver.events`,
  `gold.trending_latest`, Kafka `clicks` (T4-C); handover export `python -m t4a handover`.
* Proposed to T4-C: Kafka topic `rec_impressions` (served lists → simulated clicks).
* Needed from T4-B by 11 December 2026: confirmation of the label definition and split dates.
* Needed from T4-C by 11 December 2026: confirmation of `rec_impressions`; their API publishes to it.

## 5. Problems and risks
* Slow download of the real data → download at the university / overnight (resumable).
* Streaming latency: micro-batches take 10–24 s (> 10 s trigger) because five queries share one
  2 GB driver; plan: separate silver from bronze, tune trigger and `maxOffsetsPerTrigger`,
  measure again (before/after).
* Laptop memory (Docker 7 GB): batch and streaming drivers are capped at 3 GB / 2 GB.

## 6. AI tool use
We used Claude Code (Anthropic) as an AI-assisted tool throughout the project development. It was primarily used to support the generation and implementation of technical components, including data ingestion and streaming pipelines, data quality rules, feature engineering and training-set generation, simulators, automated tests, benchmarks, and Docker configuration. We also used it to assist with structuring and preparing data contracts and technical documentation.