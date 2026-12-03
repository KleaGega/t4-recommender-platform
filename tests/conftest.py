import os

import pytest


@pytest.fixture(scope="session")
def lake(tmp_path_factory):
    """Every test session gets its own empty lake, raw folder and results folder."""
    base = tmp_path_factory.mktemp("t4a")
    os.environ.update({
        "T4A_LAKE": str(base / "lake"), "T4A_RAW": str(base / "raw"), "T4A_RESULTS": str(base / "results"),
        "T4A_CATEGORIES": "Cat_A,Cat_B", "SPARK_DRIVER_MEMORY": "2g",
    })
    from t4a import config

    config.reset()
    yield base
    config.reset()


@pytest.fixture(scope="session")
def spark(lake):
    from t4a.spark import get_spark

    s = get_spark("t4a-tests", master="local[2]",
                  conf={"spark.sql.shuffle.partitions": "4", "spark.ui.enabled": "false",
                        "spark.databricks.delta.snapshotPartitions": "2"})
    yield s
    s.stop()
