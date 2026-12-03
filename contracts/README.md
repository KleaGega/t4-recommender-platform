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
