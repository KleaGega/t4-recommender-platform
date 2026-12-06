# T4-A Progress Report: A Reviews Lakehouse
Group: Kejsi Asllani, Klea Gega · Topic 4 (Recommender system at scale) · 9 December 2026 · Repository: github.com/KleaGega/t4-recommender-platform

## 1. Status: GREEN (on plan)
The T4-A platform runs with one command (`.\t4a.ps1 up` / `docker compose up -d`) and works end to end on the **full agreed real data**: Amazon Reviews 2023, 3 categories, 5.46 M raw reviews → bronze → silver (22 quality rules, quarantine) → gold interactions and point-in-time feature tables → training set for T4-B. The click-stream simulator, the review replay, Spark Structured Streaming with trending items and the A/B feedback loop for T4-C also run on the real catalogue. All 8 data contracts are validated and all 17 automated tests pass. The full export was delivered to T4-B; the remaining work is the live integration with T4-C and the measurements on the real data.

## 2. Planned versus done
| Planned task | Status | Evidence |
|---|---|---|
| Session simulator (views, add-to-cart, purchases) driven by real popularity; review replay into Kafka | Done | PR #3 |
| Streaming aggregates of trending items (window 1 h, slide 5 min, watermark) | Done | PR #5 |
| Bronze / silver / gold tables, 22 quality rules, quarantine, idempotent MERGE | Done on real data | PR #2, PR #9 |
| User, item and interaction feature tables | Done | PR #4 |
| Point-in-time training set with Delta time travel + no-leakage test | Done (5 tests) | PR #4, `tests/test_point_in_time.py` |
| Data contracts with T4-B / T4-C | Done, `rec_impressions` v1.0.0 awaiting T4-C | PR #1, PR #8, branch `t4a/rec-impressions-v1` |
| Full agreed real data (by 4 Dec) | Done: 2 categories on 4 Dec, 3 categories on 5 Dec | PR #8 (4 Dec), PR #9 |
| Handover export to T4-B / T4-C | Done (`t4B-fullData.zip`, 8 tables + contracts + manifest) | PR #10 |
| Layout and ingestion benchmarks | Done on synthetic data; real data open | PR #6 |

## 3. Results and measurements (real data, laptop 14 GB RAM, Docker 6.7 GB)
| Table | Rows | Note |
|---|---|---|
| bronze.reviews / silver.reviews | 5,456,577 / 5,379,217 | 61,853 duplicates removed |
| gold.interactions | 5,379,217 | 3,407,132 users, 320,396 items |
| gold.user_features / gold.item_features | 4,671,565 / 4,192,779 | daily snapshots |
| gold.training_set | 1,902,272 | train 1,721,522 / val 129,050 / test 51,700 |
| gold.simulated_users · silver.events · gold.trending_latest | 5,000 · 46,460 · 150 | streaming demo run |

* **Batch run time** ≈ 25 min: silver.reviews 939 s, gold 80 s, features 73 s, training set 117 s, OPTIMIZE ≈ 6 min (silver.reviews 27 → 3 files, gold.interactions 54 → 3).
* **Improvement (before → after):** with 200 bronze files per silver micro-batch the Docker VM ran out of memory and crashed; with `silver_max_files_per_trigger = 2` (≈ 1 M rows per batch) silver.reviews finished in 15.6 min without errors.
* **Quality and correctness:** 8/8 contracts OK; 0 duplicate labels and 0 rows with a feature date ≥ label date in the training set; 17/17 tests pass (132 s).
* **Layout benchmark** (synthetic, median of 5): user history 2.43 s → 1.33 s, one month by category 0.91 s → 0.29 s with partitioning by category (400 small files → 3).
* **Streaming ingestion** (synthetic, trigger 10 s): up to 9,073 events/s produced, 0 lost, 0 duplicates, latency p95 18.8 s.
* **A/B loop** (stub for T4-C, real catalogue): 2,000 impressions → 701 feedback events, 0 mismatches; CTR A (popular) 22.1 % [19.6–24.7] vs. B (favourite category) 28.3 % [25.5–31.1].
* Cloud credit used: 0 (everything runs locally in Docker).

## 4. Integration
* **Delivered:** full export `t4B-fullData.zip` to T4-B on 5 Dec and to T4-C on <date>; contracts for 5 tables to T4-B and 3 tables + 3 Kafka topics to T4-C.
* **Contract changes:** third category `Video_Games` for denser user-item data (PR #9), approval by T4-B <pending / link>; `rec_impressions` 0.1.0 → 1.0.0, PR <#> awaiting approval by T4-C.
* **Needed from T4-B by 11 Dec:** approval of the 3 categories; decision whether T4-A provides a 5-core table (825,521 interactions, 95,774 users).
* **Needed from T4-C by 11 Dec:** approval of `rec_impressions`; choice between the shared docker-compose (live Kafka) and an export of `silver.events` / `gold.trending_latest`.

## 5. Problems and risks
* **Memory:** the Docker VM crashed during silver on the real data → bounded micro-batches (above) and Oracle services stopped before Spark runs.
* **Stale Kafka messages:** after rebuilding the lake, streaming first read old synthetic clicks (0 % in catalogue) → topics and stream tables were reset; now 100 % of clicks match the catalogue.
* **Sparse data:** 1.6 interactions per user; cold-start users 71 % (train), 63 % (val), 72 % (test). Communicated to T4-B with the 5-core alternative.
* **Streaming latency:** micro-batches take 10–24 s (> 10 s trigger) → planned before/after improvement.
* **Disk:** about 9 GB free on the laptop → remove unused Docker images.

## 6. Plan until 12 January
| Task | Owner |
|---|---|
| Rerun layout and ingestion benchmarks on the real data | <name> |
| Streaming latency improvement with before/after numbers | <name> |
| Live A/B loop with the T4-C API instead of the stub | <name> |
| 5-core table and support for T4-B (if requested) | <name> |
| Technical report (5–7 pages) and README for reproduction | both |

## 7. Individual contribution
| Student | Main tasks | Hours (approx.) | Commits |
|---|---|---|---|
| Klea Gega | project skeleton and Docker, data contracts, batch pipeline bronze/silver/gold, simulator and review replay, real data with Video_Games, handover | <hours> | 6 (PR #1, #2, #3, #9, #10) |
| Kejsi Asllani | point-in-time features and training set, streaming and trending, benchmarks, synthetic data generator, download module, real-data evidence (2 categories) | <hours> | 7 (PR #4, #5, #6, #7, #8) |

## 8. AI tool use
We used Claude Code (Anthropic) as an AI-assisted tool throughout the project development. It was primarily used to support the generation and implementation of technical components, including data ingestion and streaming pipelines, data quality rules, feature engineering and training-set generation, simulators, automated tests, benchmarks, and Docker configuration. We also used it to assist with structuring and preparing data contracts and technical documentation, and to draft this progress report from our own measurements, which we reviewed and edited.
