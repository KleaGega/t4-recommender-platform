# Data contracts of Topic 4

Every interface between T4-A, T4-B and T4-C is a YAML file in this folder: schema, partitioning,
update frequency, quality guarantees and owner. A contract changes **only through a pull
request approved by both groups it connects**; bump `version` (major = breaking change).

| File | Interface | Producer → consumer |
|---|---|---|
| `gold_interactions.yaml` | all interactions, integer ids for ALS | T4-A → T4-B, T4-C |
| `gold_items.yaml` | item catalogue and text | T4-A → T4-B, T4-C |
| `gold_user_features.yaml`, `gold_item_features.yaml` | event-time feature snapshots | T4-A → T4-B, T4-C |
| `gold_training_set.yaml` | point-in-time training set, time split | T4-A → T4-B |
| `gold_simulated_users.yaml` | simulated population for the A/B test | T4-A → T4-C |
| `silver_events.yaml` | validated click-stream (CTR per variant) | T4-A → T4-C |
| `gold_trending_latest.yaml` | streaming top-N per category | T4-A → T4-C |
| `kafka_clicks.yaml`, `kafka_reviews.yaml` | Kafka topics | T4-A → T4-A streaming / T4-C |
| `kafka_rec_impressions.yaml` | served recommendation lists (**proposal**) | T4-C → T4-A feedback simulator |

## Shared baseline (agreed for the whole topic)

* Data: Amazon Reviews 2023, categories in `conf/pipeline.yaml` (`All_Beauty`, `Video_Games`,
  `Musical_Instruments`); MovieLens 32M only for quick experiments of T4-B.
* Software: Python 3.11, Spark 3.5.3, Delta Lake 3.2.1, Kafka 3.8.0 (KRaft), Java 17;
  the `docker-compose.yml` of this repository.
* Time split (event time): train `< 2023-01-01` ≤ val `< 2023-04-01` ≤ test `≤ 2023-06-30`;
  reviews from `2023-07-01` arrive as a stream.

## How T4-B / T4-C read the data

Same machine (shared Docker volume): read the Delta paths directly, e.g.

```python
spark.read.format("delta").load("/workspace/lake/gold/training_set").where("split = 'train'")
```

Other machine: `python -m t4a handover --sample-permille 50` (5 % of users) or `handover`
(everything) writes Parquet + manifest + these contracts to `data/handover/<tag>.zip`.

```python
import pandas as pd
train = pd.read_parquet("handover/parquet/training_set")      # or spark.read.parquet(...)
```

Check a delivery against the contracts: `python -m t4a validate`.

-----------------------------------------------------------------------------------------------------------------------------

## Agreed data volume (T4-A, December 2026)

**Source.** Amazon Reviews 2023 (McAuley Lab; Hou et al., 2024, arXiv:2403.03952), reviews and item metadata.

**Categories.** `All_Beauty`, `Digital_Music` and `Video_Games` (3 of the 2-4 categories suggested for Topic 4). `Video_Games` was added on 2026-12-05 to get denser user-item data. The size fits a laptop with about 14 GB RAM (6.7 GB for Docker); silver reads at most 2 bronze files per micro-batch (`streaming.silver_max_files_per_trigger`) to keep the driver within that memory.

**Volume** (checked by `.\t4a.ps1 validate`, all 8 data contracts OK on 2026-12-05):

| Table | Rows |
|---|---|
| bronze.reviews | 5,456,577 |
| gold.interactions | 5,379,217 (3,407,132 users, 320,396 items) |
| gold.items | 320,396 |
| gold.user_features | 4,671,565 |
| gold.item_features | 4,192,779 |
| gold.training_set | 1,902,272 (train 1,721,522 / val 129,050 / test 51,700) |
| gold.simulated_users | 5,000 |
| silver.events (streaming, short demo run) | 46,460 |
| gold.trending_latest (streaming) | 150 (top 50 per category) |

The batch pipeline needs about 25 minutes on this machine (silver.reviews alone about 16 minutes).

**Known limitations.** The data are still sparse (about 1.6 interactions per user). The share of cold-start users is 0.71 in train, 0.63 in val and 0.72 in test. T4-B may apply a k-core filter or use MovieLens 32M for quick experiments.

**How to obtain the data.** Raw data and exports are not stored in Git. Download and rebuild with:

    python -m t4a.data.download --categories "All_Beauty,Digital_Music,Video_Games"
    .\t4a.ps1 batch

A full export for T4-B and T4-C is created with `.\t4a.ps1 handover` (writes `data/handover/full_<date>.zip`) and shared outside Git as `t4B-fullData.zip` (export of 2026-12-05).