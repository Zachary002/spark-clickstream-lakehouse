"""Silver 层：清洗、去重、会话化、维表富化。
Silver layer: cleaning, dedup, sessionization, dimension enrichment.

Silver 的契约 / The silver contract:
    - exactly-once: at-least-once 投递产生的重复按 event_id 消除。
      dedup by event_id turns at-least-once delivery into exactly-once storage.
    - 无爬虫: UA 规则 + 行为速率双重识别。 bot-free via UA rules + velocity.
    - 会话化: 30 分钟无操作切分(行业惯例, GA 同款), 纯窗口函数实现。
      sessionized with the standard 30-min inactivity rule, pure window functions.
    - 按 event_date 重分区: bronze 按"到达日"存, silver 按"发生日"存 ——
      迟到数据在这一步归位。 repartitioned by event_date: bronze stores by
      arrival day, silver by occurrence day — late data gets re-homed here.
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lakehouse import config, io_utils

SESSION_GAP_S = 30 * 60          # 30 分钟无操作 = 新会话 / 30-min inactivity rule
BOT_UA_PATTERN = "(?i)(bot|crawler|spider|scraper)"   # UA 特征 / UA signature
BOT_DAILY_EVENTS = 500           # 单用户单日事件数熔断线 / per-user daily event circuit-breaker

# 漏斗阶段序数: 会话最深到达哪一步 / funnel stage ordinal per event type
FUNNEL_STAGE = {"page_view": 1, "view_item": 2, "add_to_cart": 3,
                "begin_checkout": 4, "purchase": 5}


# ══════════════════════════════════════════ 可复用变换 / reusable transforms
# 拆成纯函数以便: ① 全量/增量两条路径共用 ② pytest 直接喂小 DataFrame 测试。
# Pure functions so that ① full & incremental paths share code ② pytest can
# feed tiny DataFrames straight in.

def deduplicate(events: DataFrame) -> DataFrame:
    """按 event_id 去重, 保留最早入湖的那条 / keep the earliest-ingested copy.

    典型面试题: dropDuplicates 不保证保留哪条; 要确定性就用窗口 row_number。
    Interview classic: dropDuplicates keeps an arbitrary row; use a window
    row_number for a deterministic winner.
    """
    w = Window.partitionBy("event_id").orderBy("ingest_date", "_ingested_at", "_source_file")
    return (events.withColumn("_rn", F.row_number().over(w))
                  .filter(F.col("_rn") == 1).drop("_rn"))


def filter_bots(events: DataFrame) -> tuple[DataFrame, DataFrame]:
    """分离人类与爬虫流量 / split human vs bot traffic.

    双保险: UA 特征(抓已声明的爬虫) + 单日事件速率熔断(抓伪装者)。
    Two nets: UA signature (declared bots) + daily-velocity breaker (stealth).
    返回 (humans, bots) 两个 DataFrame / returns (humans, bots).
    """
    by_ua = F.col("user_agent").rlike(BOT_UA_PATTERN)
    # 单用户单日事件数 — 窗口聚合而非 groupBy+join, 少一次 shuffle
    # per-user-per-day event count via window agg (one shuffle fewer than groupBy+join)
    w = Window.partitionBy("user_id", "event_date")
    events = events.withColumn("_daily_ev", F.count("*").over(w))
    is_bot = by_ua | (F.col("_daily_ev") > BOT_DAILY_EVENTS)
    return (events.filter(~is_bot).drop("_daily_ev"),
            events.filter(is_bot).drop("_daily_ev"))


def sessionize(events: DataFrame) -> DataFrame:
    """30 分钟规则切会话 / cut sessions with the 30-minute rule.

    实现: 对每个用户按时间排序, 与上一事件的间隔 > 30min 记一次"开新会话",
    对该标记做前缀和得到会话序号 — 两个窗口函数, 零自连接。
    Per user ordered by time: gap > 30min flags a new session; a running sum
    of flags yields the session ordinal — two window functions, no self-join.
    """
    w_user = Window.partitionBy("user_id").orderBy("event_ts", "event_id")
    gap = F.col("event_ts").cast("double") - F.lag(F.col("event_ts").cast("double")).over(w_user)
    events = events.withColumn(
        "_new_sess", F.when(gap.isNull() | (gap > SESSION_GAP_S), 1).otherwise(0)
    )
    seq = F.sum("_new_sess").over(w_user.rowsBetween(Window.unboundedPreceding, 0))
    return (events.withColumn("session_id",
                              F.concat_ws("-", "user_id", F.format_string("s%04d", seq)))
                  .drop("_new_sess"))


def enrich(events: DataFrame, users: DataFrame, products: DataFrame) -> DataFrame:
    """维表富化 / dimension enrichment.

    products 仅千行级 → broadcast join, 避免对 450 万事件行做 shuffle
    (性能对比实测见 notebook 03)。 products is ~1k rows → broadcast join,
    sparing the 4.5M-row fact table a shuffle (benchmarked in notebook 03).
    """
    prod = F.broadcast(products.select("product_id",
                                       F.col("category").alias("category_dim")))
    usr = users.select("user_id", "signup_date", "acquisition_channel")
    return (
        events.join(prod, "product_id", "left")
        # 事件里的 category 可能缺失, 以维表为准兜底 / dim as fallback for event-side nulls
        .withColumn("category", F.coalesce("category", "category_dim")).drop("category_dim")
        .join(usr, "user_id", "left")
        .withColumn("funnel_stage", _stage_expr())
        # 迟到标记: 到达日晚于发生日 / late flag: arrived after it happened
        .withColumn("is_late", F.col("ingest_date") > F.col("event_date").cast("string"))
    )


def _stage_expr():
    """event_type → 漏斗序数的表达式 / event_type → funnel ordinal expression."""
    m = F.create_map(*[F.lit(x) for kv in FUNNEL_STAGE.items() for x in kv])
    return m[F.col("event_type")]


# ═══════════════════════════════════════════════ 全量构建 / full (re)build
def build_silver_events(spark: SparkSession) -> dict:
    """bronze → silver.events 全量重建 / full rebuild of silver.events."""
    t0 = time.time()
    bronze = io_utils.read_table(spark, f"{config.BRONZE}/events")
    users = _read_users_dim(spark)
    products = _read_products_dim(spark)

    n_bronze = bronze.count()
    deduped = deduplicate(bronze)
    n_dedup = deduped.count()
    humans, bots = filter_bots(deduped)
    n_bot = n_dedup - (n_human := humans.count())

    silver = enrich(sessionize(humans), users, products)
    io_utils.write_table(silver, f"{config.SILVER}/events", partition_by=["event_date"])

    # 行数守恒: bronze = silver + 去掉的重复 + 去掉的爬虫 / conservation of rows
    metrics = {"rows_in": n_bronze, "dups_removed": n_bronze - n_dedup,
               "bot_events_removed": n_bot, "rows_out": n_human,
               "seconds": round(time.time() - t0, 1)}
    io_utils.record_metrics("silver_events", metrics)
    return metrics


def build_silver_sessions(spark: SparkSession) -> dict:
    """事件 → 会话粒度表 / events → session-grain table.

    会话表是分析层的主力事实表: 漏斗、转化、跳出率全在这个粒度算。
    The session table is the analytics workhorse: funnel, CVR and bounce all
    live at this grain.
    """
    t0 = time.time()
    ev = io_utils.read_table(spark, f"{config.SILVER}/events")
    sess = (
        ev.groupBy("session_id", "user_id").agg(
            F.min("event_ts").alias("session_start"),
            F.max("event_ts").alias("session_end"),
            F.count("*").alias("n_events"),
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("n_page_views"),
            F.max("funnel_stage").alias("max_stage"),
            F.sum("order_revenue").alias("revenue"),          # 非购会话自然为 null / null if no purchase
            F.max("device").alias("device"),                  # 会话内恒定, max 只是取值手段
            F.max("channel").alias("channel"),                # constant within session; max = pick-one
            F.max("acquisition_channel").alias("acquisition_channel"),
            F.max("signup_date").alias("signup_date"),
        )
        .withColumn("duration_s",
                    F.col("session_end").cast("double") - F.col("session_start").cast("double"))
        .withColumn("event_date", F.to_date("session_start"))
        .withColumn("converted", (F.col("max_stage") == 5).cast("int"))
        .withColumn("bounced", (F.col("n_events") == 1).cast("int"))      # 单事件会话=跳出
        .withColumn("is_new_user",
                    (F.col("signup_date") == F.col("event_date").cast("string")).cast("int"))
    )
    io_utils.write_table(sess, f"{config.SILVER}/sessions", partition_by=["event_date"])
    n = io_utils.read_table(spark, f"{config.SILVER}/sessions").count()
    metrics = {"rows_out": n, "seconds": round(time.time() - t0, 1)}
    io_utils.record_metrics("silver_sessions", metrics)
    return metrics


def build_silver_orders(spark: SparkSession) -> dict:
    """购买事件 → 订单表 / purchase events → order-grain table."""
    t0 = time.time()
    ev = io_utils.read_table(spark, f"{config.SILVER}/events")
    orders = ev.filter(F.col("event_type") == "purchase").select(
        "order_id", "user_id", "session_id", "event_ts", "event_date",
        F.col("order_revenue").alias("revenue"), "order_items",
        "delivery_status", "device", "channel", "acquisition_channel",
    )
    io_utils.write_table(orders, f"{config.SILVER}/orders", partition_by=["event_date"])
    n = io_utils.read_table(spark, f"{config.SILVER}/orders").count()
    metrics = {"rows_out": n, "seconds": round(time.time() - t0, 1)}
    io_utils.record_metrics("silver_orders", metrics)
    return metrics


# ═══════════════════════════════ 增量合并(Delta MERGE) / incremental merge
def merge_incremental(spark: SparkSession, ingest_date: str) -> dict:
    """把某个 ingest 分区增量合并进 silver.events / merge one arrival day in.

    迟到数据的难点: 一条迟到事件可能改写它所属用户的**会话切分**(本来断开的
    两段会话被它连起来)。所以正确的增量单位不是"这批事件", 而是"这批事件涉及
    的用户的完整历史" — 重算这些用户的会话, 再 MERGE 回去(upsert + 改写)。
    The hard part of late data: one late event can rewrite its user's session
    boundaries. The correct incremental unit is therefore not "this batch" but
    "the full history of users touched by this batch" — re-derive their
    sessions, then MERGE (upsert + restate) back.
    """
    from delta.tables import DeltaTable

    t0 = time.time()
    bronze = io_utils.read_table(spark, f"{config.BRONZE}/events")
    batch = bronze.filter(F.col("ingest_date") == ingest_date)
    # 本批涉及的用户 → 拉全历史重放(会话重述范围) / affected users → replay scope
    affected = batch.select("user_id").distinct()
    history = bronze.join(F.broadcast(affected), "user_id", "left_semi")

    humans, _ = filter_bots(deduplicate(history))
    restated = enrich(sessionize(humans),
                      _read_users_dim(spark), _read_products_dim(spark))

    tgt = DeltaTable.forPath(spark, f"{config.SILVER}/events")
    (tgt.alias("t")
        .merge(restated.alias("s"), "t.event_id = s.event_id")
        .whenMatchedUpdateAll()          # 已存在 → 会话字段可能被重述 / restate session fields
        .whenNotMatchedInsertAll()       # 新到(含迟到) → 插入 / new & late arrivals
        .execute())
    metrics = {"batch_rows": batch.count(), "affected_users": affected.count(),
               "seconds": round(time.time() - t0, 1)}
    io_utils.record_metrics(f"silver_merge_{ingest_date}", metrics)
    return metrics


# ═══════════════════════════════════════════════════════ 维表读取 / dims
def _read_users_dim(spark: SparkSession) -> DataFrame:
    return spark.read.option("header", True).csv(f"{config.RAW_DIMS}/users.csv")


def _read_products_dim(spark: SparkSession) -> DataFrame:
    return (spark.read.option("header", True).csv(f"{config.RAW_DIMS}/products.csv")
            .withColumn("price_list", F.col("price").cast("double")).drop("price"))
