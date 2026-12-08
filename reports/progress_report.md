# T4-A Progress Report: A Reviews Lakehouse
Group: Kejsi Asllani, Klea Gega · Topic 4 (Recommender system at scale) · Repository: github.com/KleaGega/t4-recommender-platform

## Introduction
Topic 4 builds a **recommender system at scale**, like the ones online shops use to suggest products, from millions of real Amazon reviews. Three groups build complementary parts of one platform: **T4-A** (our group) builds the data platform, **T4-B** trains the recommendation models (Spark ALS, a product graph in Neo4j) and **T4-C** serves the recommendations through a low-latency API and measures them with an A/B test. Our part collects, cleans and stores the data in a Delta Lake lakehouse (bronze, silver and gold layers), both in batch and as a stream through Kafka; it simulates users who browse, buy and react to recommendations; and it produces point-in-time correct feature tables and training sets, so that no model is trained with information from the future.

## 1. Status: GREEN (on plan)
The T4-A platform runs with one command (`.\t4a.ps1 up` / `docker compose up -d`) and works end to end on the **full agreed real data**: Amazon Reviews 2023, 3 categories, 5.46 M raw reviews → bronze → silver (22 quality rules) → gold → training set for T4-B. The simulator, the review replay, the streaming job with trending items and the A/B feedback loop for T4-C run on the real catalogue. All 8 data contracts are validated and all 17 tests pass. The remaining work is the live integration with T4-C and the measurements on the real data.

## 2. Planned versus done
| Planned task | Status | Evidence |
|---|---|---|
| Session simulator (views, add-to-cart, purchases) driven by real popularity; review replay into Kafka | Done | PR #3 |
| Streaming aggregates of trending items (window 1 h, slide 5 min, watermark) | Done | PR #5 |
| Bronze / silver / gold tables, 22 quality rules, quarantine, idempotent MERGE | Done on real data | PR #2, PR #9 |
| User, item and interaction feature tables | Done | PR #4 |
| Point-in-time training set with Delta time travel + no-leakage test | Done (5 tests) | PR #4, `tests/test_point_in_time.py` |
| Data contracts with T4-B / T4-C | Done, `rec_impressions` v1.0.0 awaiting T4-C | PR #1, PR #8, branch `t4a/rec-impressions-v1` |
| Full agreed real data | Done: 2 categories, then extended to 3 categories | PR #8, PR #9 |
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

| Training split | Label dates | Rows | Users | Items | Cold users | Cold items |
|---|---|---|---|---|---|---|
| train | 2020-01-01 – 2022-12-31 | 1,721,522 | 1,334,890 | 153,240 | 71.2 % | 6.1 % |
| val | 2023-01-01 – 2023-03-31 | 129,050 | 105,338 | 27,139 | 63.0 % | 4.3 % |
| test | 2023-04-01 – 2023-06-30 | 51,700 | 42,938 | 16,085 | 71.7 % | 4.7 % |

* **Batch run time** ≈ 25 min: bronze ≈ 100 s, silver.reviews 939 s (7 micro-batches), gold 80 s, features 73 s, training set 117 s, OPTIMIZE ≈ 6 min.
* **Improvement (before → after):** with 200 bronze files per silver micro-batch the Docker VM ran out of memory and crashed; with `silver_max_files_per_trigger = 2` (≈ 1 M rows per batch) silver.reviews finished in 15.6 min without errors.
* **Compaction (OPTIMIZE / Z-ORDER), files before → after:** silver.reviews 27 → 3, gold.interactions 54 → 3, gold.training_set 48 → 3, feature tables 19/18 → 1.
* **Data quality on the real data:** 61,853 duplicate reviews dropped (1.1 %), 158 very long texts flagged (warning), 1 negative helpful-vote count quarantined; 15,229 reviews from 2023-07-01 are kept for the Kafka replay.
* **Correctness:** 8/8 contracts OK; 0 duplicate labels and 0 rows with a feature date ≥ label date in the training set; 17/17 tests pass.
* **Streaming demo on the real catalogue:** 46,460 click events in silver.events, 100 % of them for items of the catalogue; gold.trending_latest with the top 50 items per category about 3 minutes after the start.
* **A/B loop** (stub for T4-C): 2,000 impressions → 555 clicks, 96 add-to-cart, 50 purchases, 0 mismatches between impressions and clicks; CTR A (popular items) 22.1 % [19.6–24.7] vs. B (favourite category) 28.3 % [25.5–31.1].
* **Layout benchmark** (synthetic, median of 5 runs): user history 2.43 s → 1.33 s and one month by category 0.91 s → 0.29 s with partitioning by category instead of 400 small files.
* **Streaming ingestion** (synthetic, trigger 10 s): up to 9,073 events/s produced and 5,877 events/s written end to end, 0 lost, 0 duplicates, latency p95 18.8 s.
* Cloud credit used: 0 (everything runs locally in Docker).

## 4. Integration
* **Delivered:** full export `t4B-fullData.zip` to T4-B and T4-C (880 MB: 8 gold tables as Parquet, contracts and a manifest with row counts, checked against the Delta tables); contracts for 5 tables to T4-B and 3 tables + 3 Kafka topics to T4-C.
* **Contract changes:** third category `Video_Games` for denser user-item data (PR #9), to be approved by T4-B; contract `rec_impressions` raised from proposal 0.1.0 to 1.0.0, to be approved by T4-C.
* **Needed from T4-B:** approval of the 3 categories; decision whether T4-A provides a 5-core table (825,521 interactions, 95,774 users).
* **Needed from T4-C:** approval of `rec_impressions`; choice between the shared docker-compose (live Kafka) and an export of `silver.events` / `gold.trending_latest`.

## 5. Problems and risks
* **Memory:** the Docker VM crashed during silver on the real data → bounded micro-batches (above).
* **Stale Kafka messages:** streaming first read old synthetic clicks (0 % in catalogue) → topics reset; now 100 % match.
* **Sparse data:** 1.6 interactions per user; cold-start users 71 % (train), 63 % (val), 72 % (test). Communicated to T4-B with the 5-core alternative.
* **Streaming latency:** micro-batches take 10–24 s (> 10 s trigger) → planned before/after improvement.
* **Disk:** about 9 GB free on the laptop (lake 13 GB inside Docker) → remove unused Docker images and old Delta files.

## 6. Plan until 12 January
* Rerun the layout and ingestion benchmarks on the real data.
* Improve the streaming latency and report the before/after numbers.
* Connect the live A/B loop to the T4-C API instead of the stub.
* Provide a 5-core table and support T4-B, if requested.
* Write the technical report (5–7 pages) and a README that lets an outsider reproduce the results.

## 7. Individual contribution
| Student | Contribution |
|---|---|
| Klea Gega | Set up the project skeleton and the Docker environment and wrote the data contracts with T4-B and T4-C. Built the batch pipeline from bronze to silver to gold, with the quality rules, the quarantine and the idempotent MERGE, and the click-stream simulator, the review replay and the feedback simulator that closes the A/B loop. Ran the pipeline on the full real data with the third category, solved the memory problem of the silver job and prepared the export for the other groups. |
| Kejsi Asllani | Built the point-in-time feature snapshots and the training set with Delta time travel, and the Spark Structured Streaming job with the trending items. Wrote the layout and ingestion benchmarks, the synthetic data generator and the download module for Amazon Reviews 2023, ran the first real-data load with two categories and documented the agreed data volume. |
## 8. AI tool use
We used Claude Code (Anthropic) as an AI-assisted tool throughout the project development. It was primarily used to support the generation and implementation of technical components, including data ingestion and streaming pipelines, data quality rules, feature engineering and training-set generation, simulators, automated tests, benchmarks, and Docker configuration. We also used it to assist with structuring and preparing data contracts and technical documentation, and to draft this progress report from our own measurements, which we reviewed and edited.
