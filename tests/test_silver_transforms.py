"""Silver 变换单元测试：手工构造微型输入, 断言精确输出。
Silver transform unit tests: hand-crafted micro-inputs, exact assertions.

这是"Spark 作业怎么测"的标准答案: 把变换写成纯函数(DataFrame→DataFrame),
用 4-5 行的小表钉死边界行为, 不碰磁盘、不依赖数据规模。
The canonical answer to "how do you test Spark jobs": transforms as pure
DataFrame→DataFrame functions, pinned by 4-5 row tables at the boundaries.
"""

from datetime import datetime, timedelta

from pyspark.sql import functions as F

from lakehouse.silver import deduplicate, filter_bots, sessionize

TS = datetime(2026, 5, 1, 10, 0, 0)


def _ts(minutes: float) -> datetime:
    """基准时刻 + N 分钟 / base time + N minutes."""
    return TS + timedelta(minutes=minutes)


def _events(spark, rows):
    """rows: (event_id, user_id, ts, ingest_date, user_agent) 的简写构造器."""
    return spark.createDataFrame(
        rows, "event_id string, user_id string, event_ts timestamp, "
              "ingest_date string, user_agent string"
    )


# ══════════════════════════════════════════════════════ 去重 / dedup
def test_dedup_keeps_exactly_one(spark):
    df = _events(spark, [
        ("e1", "u1", TS, "2026-05-01", "ua"),
        ("e1", "u1", TS, "2026-05-02", "ua"),      # 迟到的重复投递 / late duplicate
        ("e2", "u1", TS, "2026-05-01", "ua"),
    ]).withColumn("_ingested_at", F.current_timestamp()) \
      .withColumn("_source_file", F.lit("f"))
    out = deduplicate(df)
    assert out.count() == 2


def test_dedup_keeps_earliest_arrival(spark):
    """确定性: 保留最早到达的那份(按 ingest_date 排序)。
    deterministic: the earliest arrival wins."""
    df = _events(spark, [
        ("e1", "u1", TS, "2026-05-03", "ua"),
        ("e1", "u1", TS, "2026-05-01", "ua"),
    ]).withColumn("_ingested_at", F.current_timestamp()) \
      .withColumn("_source_file", F.lit("f"))
    kept = deduplicate(df).collect()[0]
    assert kept["ingest_date"] == "2026-05-01"


# ══════════════════════════════════════════════ 会话化 / sessionization
def test_sessionize_splits_on_30min_gap(spark):
    """间隔 29min 同会话, 31min 切新会话 / 29min stays, 31min splits."""
    df = _events(spark, [
        ("e1", "u1", _ts(0), "d", "ua"),
        ("e2", "u1", _ts(29), "d", "ua"),          # 29 分钟 → 同会话
        ("e3", "u1", _ts(29 + 31), "d", "ua"),     # 再隔 31 分钟 → 新会话
    ])
    out = {r["event_id"]: r["session_id"] for r in sessionize(df).collect()}
    assert out["e1"] == out["e2"]
    assert out["e2"] != out["e3"]
    assert out["e1"].startswith("u1-s")


def test_sessionize_users_are_independent(spark):
    """不同用户互不影响, 各自从 s0001 计数 / users don't interfere."""
    df = _events(spark, [
        ("e1", "u1", _ts(0), "d", "ua"),
        ("e2", "u2", _ts(1), "d", "ua"),
        ("e3", "u1", _ts(60), "d", "ua"),
    ])
    out = sessionize(df)
    assert out.select("session_id").distinct().count() == 3               # u1×2 + u2×1
    per_user = out.filter(F.col("user_id") == "u2").collect()
    assert per_user[0]["session_id"] == "u2-s0001"


def test_sessionize_exact_boundary_stays(spark):
    """恰好 30:00 属于同会话(规则是 >30min 才切) / exactly 30:00 stays together."""
    df = _events(spark, [
        ("e1", "u1", _ts(0), "d", "ua"),
        ("e2", "u1", _ts(30), "d", "ua"),
    ])
    out = sessionize(df).select("session_id").distinct()
    assert out.count() == 1


# ══════════════════════════════════════════════════ 爬虫过滤 / bot filter
def test_filter_bots_by_user_agent(spark):
    df = _events(spark, [
        ("e1", "u1", TS, "d", "Mozilla/5.0 (iPhone)"),
        ("e2", "b1", TS, "d", "StatsCrawler/2.1 (+https://x/bot)"),
        ("e3", "b2", TS, "d", "googlebot/2.1"),
    ]).withColumn("event_date", F.to_date("event_ts"))
    humans, bots = filter_bots(df)
    assert humans.count() == 1 and bots.count() == 2


def test_filter_bots_by_velocity(spark):
    """UA 正常但单日 501 事件 → 速率熔断 / normal UA but 501 events/day trips
    the velocity breaker."""
    rows = [(f"e{i}", "u9", TS, "d", "Mozilla/5.0") for i in range(501)] \
         + [("h1", "u1", TS, "d", "Mozilla/5.0")]
    df = _events(spark, rows).withColumn("event_date", F.to_date("event_ts"))
    humans, bots = filter_bots(df)
    assert bots.count() == 501
    assert humans.collect()[0]["user_id"] == "u1"
