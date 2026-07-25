"""湖仓读写工具 / lake IO helpers.

表格式由 ``LAKEHOUSE_FORMAT`` 控制(默认 delta, 可切 parquet)——
一处切换, 全流水线生效, 也方便在不带 Delta 的集群上运行。
Table format is driven by ``LAKEHOUSE_FORMAT`` (default delta, parquet as a
fallback) — one switch flips the whole pipeline, e.g. for clusters without Delta.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from lakehouse import config


def table_format() -> str:
    return os.environ.get("LAKEHOUSE_FORMAT", "delta")


def write_table(df: DataFrame, path: str, partition_by: list[str] | None = None,
                mode: str = "overwrite") -> None:
    """写一张湖仓表 / write one lake table.

    overwrite + overwriteSchema: 全量重建时允许 schema 演进(Delta 默认拒绝
    schema 变化, 这是它防脏写的护栏, 全量重建场景显式放开)。
    overwrite + overwriteSchema lets full rebuilds evolve the schema (Delta
    blocks schema drift by default — a guardrail we explicitly lift here).
    """
    w = df.write.format(table_format()).mode(mode)
    if table_format() == "delta" and mode == "overwrite":
        w = w.option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.save(path)


def read_table(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format(table_format()).load(path)


# ---------------------------------------------------- 运行指标 / run metrics
# 各阶段把行数等指标写进同一个 json, 供数据质量层做"行数守恒"对账。
# Every stage appends row counts etc. to one json; the DQ layer uses them
# for conservation-of-rows accounting.
METRICS_PATH = config.REPORTS_DIR / "pipeline_metrics.json"


def record_metrics(stage: str, metrics: dict) -> None:
    """把一个阶段的指标合并进指标文件 / merge one stage's metrics into the file."""
    config.REPORTS_DIR.mkdir(exist_ok=True)
    existing = json.loads(METRICS_PATH.read_text()) if METRICS_PATH.exists() else {}
    existing[stage] = metrics
    METRICS_PATH.write_text(json.dumps(existing, indent=2))


def load_metrics() -> dict:
    return json.loads(METRICS_PATH.read_text()) if METRICS_PATH.exists() else {}
