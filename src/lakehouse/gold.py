"""Gold 层：面向业务的数据集市。
Gold layer: business-facing marts.

Gold 的契约 / The gold contract:
    - 每张表回答一类业务问题, 粒度在表名里说清楚。
      each table answers one class of question, grain stated in its name.
    - 只从 silver 读(绝不回头碰 bronze) — 层间依赖单向。
      reads silver only, never bronze — dependencies point one way.
    - 表都很小(日/周/用户粒度), 下游 BI 直接查。
      tables are small (day/week/user grain), ready for BI.
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lakehouse import config, io_utils


def _sessions(spark) -> DataFrame:
    return io_utils.read_table(spark, f"{config.SILVER}/sessions")


def _orders(spark) -> DataFrame:
    return io_utils.read_table(spark, f"{config.SILVER}/orders")


# ═══════════════════════════════════════════════ 日核心指标 / daily KPIs
def build_daily_kpis(spark: SparkSession) -> None:
    """日粒度经营看板: DAU、会话、转化、GMV、客单价、跳出率。
    Daily ops dashboard: DAU, sessions, CVR, GMV, AOV, bounce rate."""
    sess = _sessions(spark)
    kpis = (
        sess.groupBy("event_date").agg(
            F.countDistinct("user_id").alias("dau"),
            F.count("*").alias("sessions"),
            F.sum("n_events").alias("events"),
            F.sum("converted").alias("conversions"),
            F.sum("revenue").alias("gmv"),
            F.avg("bounced").alias("bounce_rate"),
            F.avg("duration_s").alias("avg_session_s"),
            F.sum("is_new_user").alias("new_users"),
        )
        # ANSI 模式下除零会抛异常, 比率一律 try_divide(零转化日 → aov=null)
        # ANSI mode throws on divide-by-zero; ratios use try_divide throughout
        .withColumn("cvr", F.try_divide("conversions", "sessions"))
        .withColumn("aov", F.try_divide("gmv", "conversions"))
        .orderBy("event_date")
    )
    io_utils.write_table(kpis, f"{config.GOLD}/daily_kpis")


# ══════════════════════════════════════════════════ 漏斗 / funnel marts
def build_funnel(spark: SparkSession) -> None:
    """日×渠道漏斗: 每阶段到达的会话数 / daily×channel funnel: sessions per stage.

    max_stage ≥ k 即"到达第 k 阶段" — 条件聚合一次扫描出全部阶段。
    max_stage ≥ k means "reached stage k" — one scan, conditional aggregation.
    """
    sess = _sessions(spark)
    stage_cols = [
        F.count("*").alias("sessions"),
        F.sum((F.col("max_stage") >= 2).cast("int")).alias("product_views"),
        F.sum((F.col("max_stage") >= 3).cast("int")).alias("carts"),
        F.sum((F.col("max_stage") >= 4).cast("int")).alias("checkouts"),
        F.sum((F.col("max_stage") >= 5).cast("int")).alias("purchases"),
    ]
    io_utils.write_table(sess.groupBy("event_date").agg(*stage_cols).orderBy("event_date"),
                         f"{config.GOLD}/funnel_daily")
    io_utils.write_table(
        sess.groupBy("event_date", "channel").agg(*stage_cols),
        f"{config.GOLD}/funnel_channel_daily")
    io_utils.write_table(
        sess.groupBy("event_date", "device").agg(*stage_cols),
        f"{config.GOLD}/funnel_device_daily")


# ═══════════════════════════════════════════ 渠道日表 / channel daily
def build_channel_daily(spark: SparkSession) -> None:
    sess = _sessions(spark)
    ch = (
        sess.groupBy("event_date", "channel").agg(
            F.count("*").alias("sessions"),
            F.sum("converted").alias("conversions"),
            F.sum("revenue").alias("gmv"),
        )
        .withColumn("cvr", F.try_divide("conversions", "sessions"))
    )
    io_utils.write_table(ch, f"{config.GOLD}/channel_daily")


# ════════════════════════════════════════ 周留存 cohort / weekly retention
def build_retention(spark: SparkSession) -> None:
    """周注册 cohort × 第 N 周的活跃留存 / weekly signup cohort × week-N retention.

    经典自连接形态: (用户,注册周) × (用户,活跃周) → week_number = 周差。
    The classic shape: (user, cohort week) joined to (user, active week);
    week_number is their difference in weeks.
    """
    sess = _sessions(spark)
    # 只看窗口内注册的用户(有完整第 0 周) / only in-window signups have a full week 0
    cohort = (
        sess.filter(F.col("signup_date") >= F.lit(str(config.START_DATE)))
        .select("user_id", F.date_trunc("week", F.col("signup_date").cast("date")).alias("cohort_week"))
        .distinct()
    )
    active = sess.select("user_id",
                         F.date_trunc("week", "event_date").alias("active_week")).distinct()
    ret = (
        cohort.join(active, "user_id")
        .withColumn("week_number",
                    (F.datediff("active_week", "cohort_week") / 7).cast("int"))  # 整数周差 / whole weeks
        .filter(F.col("week_number") >= 0)
        .groupBy("cohort_week", "week_number")
        .agg(F.countDistinct("user_id").alias("retained"))
    )
    # 每个 cohort 的基数 = 第 0 周人数(注册即活跃) / cohort size = week-0 heads
    size = ret.filter(F.col("week_number") == 0).select(
        "cohort_week", F.col("retained").alias("cohort_size"))
    ret = (ret.join(size, "cohort_week")
              .withColumn("retention_rate", F.col("retained") / F.col("cohort_size")))
    io_utils.write_table(ret, f"{config.GOLD}/retention_cohorts")


# ═══════════════════════════════════════════════ RFM 分层 / RFM segments
RFM_SEGMENTS = {
    # (R 分, F 分) → 段位; M 用于段内排序展示 / (R score, F score) → segment
    "champions": "r_score >= 4 AND f_score >= 4",
    "loyal": "r_score >= 3 AND f_score >= 3",
    "promising_new": "r_score >= 4 AND f_score <= 2",
    "at_risk": "r_score <= 2 AND f_score >= 3",
    "hibernating": "r_score <= 2 AND f_score <= 2",
}


def build_rfm(spark: SparkSession) -> None:
    """购买用户的 RFM 五分位分层 / RFM quintile segmentation of purchasers.

    ntile(5) 的坑: 它按行数均分而不是按值域, 大量并列值时边界随机 —
    对 F 这类离散计数要心里有数(面试常问)。
    ntile(5) splits by row count, not by value range; with heavy ties the
    boundary within a tie-group is arbitrary — know this for discrete F.
    """
    orders = _orders(spark)
    # as-of 日 = 数据里最后一天的次日(从数据推导, 不硬编码窗口长度)
    # as-of = day after the last date IN THE DATA (derived, not hardcoded)
    asof = orders.agg(F.date_add(F.max("event_date"), 1)).collect()[0][0]
    rfm = orders.groupBy("user_id").agg(
        F.datediff(F.lit(asof), F.max("event_date")).alias("recency_days"),
        F.count("*").alias("frequency"),
        F.sum("revenue").alias("monetary"),
    )
    rfm = (
        rfm.withColumn("r_score", F.ntile(5).over(Window.orderBy(F.desc("recency_days"))))
        .withColumn("f_score", F.ntile(5).over(Window.orderBy("frequency")))
        .withColumn("m_score", F.ntile(5).over(Window.orderBy("monetary")))
    )
    seg = F.lit("other")
    for name, cond in reversed(list(RFM_SEGMENTS.items())):               # 低优先级先铺底
        seg = F.when(F.expr(cond), name).otherwise(seg)                    # 高优先级后覆盖
    io_utils.write_table(rfm.withColumn("segment", seg), f"{config.GOLD}/rfm_segments")


# ═══════════════════════════════════════ 品类表现 / category performance
def build_category_performance(spark: SparkSession) -> None:
    """日×品类的浏览/加购行为 / daily×category browse & cart behavior.

    订单未建行项目粒度(刻意收敛范围), 购买归因停在会话级 — 文档已声明。
    Order line items are deliberately out of scope; purchase attribution
    stays at session grain (documented).
    """
    ev = io_utils.read_table(spark, f"{config.SILVER}/events")
    cat = (
        ev.filter(F.col("category").isNotNull())
        .groupBy("event_date", "category").agg(
            F.sum((F.col("event_type") == "view_item").cast("int")).alias("item_views"),
            F.sum((F.col("event_type") == "add_to_cart").cast("int")).alias("cart_adds"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", F.col("price"))).alias("cart_value"),
        )
        .withColumn("cart_rate", F.try_divide("cart_adds", "item_views"))
    )
    io_utils.write_table(cat, f"{config.GOLD}/category_performance")


def build_all(spark: SparkSession) -> dict:
    """构建全部 gold 表 / build every gold mart."""
    t0 = time.time()
    for fn in (build_daily_kpis, build_funnel, build_channel_daily,
               build_retention, build_rfm, build_category_performance):
        fn(spark)
    metrics = {"tables": 8, "seconds": round(time.time() - t0, 1)}
    io_utils.record_metrics("gold", metrics)
    return metrics
