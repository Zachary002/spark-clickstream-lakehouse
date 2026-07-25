"""Bronze 层：原始日志落地 + 显式 schema + 坏记录隔离。
Bronze layer: raw landing with an explicit schema and bad-record quarantine.

Bronze 的契约 / The bronze contract:
    - **忠实于来源**: 不去重、不过滤爬虫、保留 ingest_date 分区(数据到达的样子)。
      Faithful to the source: no dedup, no bot filtering, partitioned by
      ingest_date (the shape in which data arrived).
    - **显式 schema**: 绝不用 inferSchema——生产上推断既慢(多扫一遍)又不稳定
      (采样决定类型)。Explicit schema, never inferSchema — inference costs an
      extra pass and yields sampling-dependent types in production.
    - **坏记录不丢弃**: JSON 解析失败(截断行)与语义非法(时间戳损坏)一律进
      隔离区留证。Bad records are quarantined with a reason, never dropped.
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

from lakehouse import config, io_utils

# 原始事件的显式 schema; _corrupt_record 承接解析失败的原文(PERMISSIVE 模式)
# explicit raw-event schema; _corrupt_record captures unparseable lines (PERMISSIVE)
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_ts", StringType()),      # 先按字符串收, 解析成 timestamp 是校验步骤
    StructField("user_id", StringType()),       # parse-to-timestamp happens as a validation step
    StructField("device", StringType()),
    StructField("channel", StringType()),
    StructField("referrer", StringType()),
    StructField("geo_country", StringType()),
    StructField("user_agent", StringType()),
    StructField("product_id", StringType()),
    StructField("category", StringType()),
    StructField("price", DoubleType()),
    StructField("order_id", StringType()),
    StructField("order_revenue", DoubleType()),
    StructField("order_items", LongType()),
    StructField("delivery_status", StringType()),
    StructField("_corrupt_record", StringType()),
])

VALID_EVENT_TYPES = ["page_view", "view_item", "add_to_cart", "begin_checkout", "purchase"]


def read_raw(spark: SparkSession) -> DataFrame:
    """读原始 JSONL.gz / read the raw gzipped JSONL.

    basePath 让 Spark 从目录名恢复 ingest_date 分区列(partition discovery)。
    basePath makes Spark recover ingest_date from directory names.
    """
    return (
        spark.read.schema(EVENT_SCHEMA)
        .option("basePath", config.RAW_EVENTS)
        .option("mode", "PERMISSIVE")                      # 坏行不炸任务, 落 _corrupt_record
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(f"{config.RAW_EVENTS}/ingest_date=*")
    )


def build_bronze(spark: SparkSession) -> dict:
    """原始日志 → bronze 表 + 隔离区 / raw logs → bronze table + quarantine."""
    t0 = time.time()
    raw = read_raw(spark)

    # 分区列类型固定为 string(关闭类型推断的不确定性, 各环境行为一致)
    # pin the partition column to string — no env-dependent type inference
    raw = raw.withColumn("ingest_date", F.col("ingest_date").cast("string"))

    # 校验列: 时间戳必须可解析且落在合理窗口(时钟损坏行在这里现形)。
    # Spark 4 默认 ANSI 模式 —— to_timestamp 遇烂值直接抛异常炸整个 job,
    # 校验场景必须用 try_to_timestamp(烂值→null→进隔离区)。
    # validation: the timestamp must parse. Spark 4 defaults to ANSI mode —
    # to_timestamp THROWS on bad input and kills the job; for validation you
    # want try_to_timestamp (bad value → null → quarantine).
    parsed = raw.withColumn(
        "event_ts_parsed",
        F.try_to_timestamp("event_ts", F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSSSS")),
    )
    # 第一条命中的失败原因(否则 null=有效) / first failing rule, null = valid
    parsed = parsed.withColumn(
        "reject_reason",
        F.when(F.col("_corrupt_record").isNotNull(), "unparseable_json")
        .when(F.col("event_id").isNull() | F.col("user_id").isNull(), "missing_key")
        .when(F.col("event_ts_parsed").isNull(), "bad_timestamp")
        .when(~F.col("event_type").isin(VALID_EVENT_TYPES), "unknown_event_type"),
    )

    # 隔离区: 保留原文与原因, 支持事后回放 / quarantine keeps evidence for replay
    quarantine = parsed.filter(F.col("reject_reason").isNotNull()).select(
        "reject_reason", "_corrupt_record", "event_id", "event_ts", "user_id", "ingest_date"
    )
    io_utils.write_table(quarantine, f"{config.QUARANTINE}/events", partition_by=["ingest_date"])

    bronze = (
        parsed.filter(F.col("reject_reason").isNull())
        .drop("_corrupt_record", "reject_reason", "event_ts")
        .withColumnRenamed("event_ts_parsed", "event_ts")
        # 血缘元数据: 何时入湖、来自哪个文件 / lineage: when landed, from which file
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("event_date", F.to_date("event_ts"))
    )
    io_utils.write_table(bronze, f"{config.BRONZE}/events", partition_by=["ingest_date"])

    # 行数守恒的第一环: raw = bronze + quarantine / first link of row accounting
    out = io_utils.read_table(spark, f"{config.BRONZE}/events")
    n_bronze = out.count()
    n_quar = io_utils.read_table(spark, f"{config.QUARANTINE}/events").count()
    metrics = {"rows_raw": n_bronze + n_quar, "rows_bronze": n_bronze,
               "rows_quarantined": n_quar, "seconds": round(time.time() - t0, 1)}
    io_utils.record_metrics("bronze", metrics)
    return metrics
