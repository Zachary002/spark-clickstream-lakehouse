"""数据质量层：跨层一致性校验。
Data-quality layer: cross-layer consistency checks.

理念 / Philosophy:
    数据管道最贵的事故是"悄悄算错" — 行数悄悄少了 3%、GMV 两张表对不上。
    所以每次跑完流水线都执行一组**可对账的硬校验**, error 级失败直接非零退出
    (CI 友好)。 The costliest pipeline failure is the silent one — 3% of rows
    quietly gone, GMV disagreeing between tables. So every run ends with hard,
    reconcilable checks; an error-severity failure exits non-zero (CI-ready).

行数守恒公式 / conservation of rows:
    raw = bronze + quarantined
    bronze = silver + duplicates_removed + bot_events_removed
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Callable

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse import config, io_utils


@dataclass
class CheckResult:
    name: str
    layer: str
    severity: str       # error(必须过) / warn(带宽容忍) — error must pass, warn tolerated
    passed: bool
    observed: str
    expectation: str


def _read(spark, rel):
    return io_utils.read_table(spark, f"{config.DATA_ROOT}/lake/{rel}")


# ═══════════════════════════════════════════════════ 校验清单 / the checks
def check_row_accounting(spark) -> CheckResult:
    """行数守恒: bronze = silver + 重复 + 爬虫 / conservation of rows."""
    m = io_utils.load_metrics()
    b, s = m["bronze"], m["silver_events"]
    lhs = b["rows_bronze"]
    rhs = s["rows_out"] + s["dups_removed"] + s["bot_events_removed"]
    return CheckResult("row_accounting", "bronze→silver", "error", lhs == rhs,
                       f"bronze={lhs:,} vs silver+dups+bots={rhs:,}",
                       "every removed row is attributed to a named cause")


def check_event_id_unique(spark) -> CheckResult:
    """去重后 event_id 必须全局唯一 / event_id must be unique post-dedup."""
    ev = _read(spark, "silver/events")
    total, distinct = ev.select(
        F.count("*"), F.countDistinct("event_id")).collect()[0]
    return CheckResult("event_id_unique", "silver", "error", total == distinct,
                       f"rows={total:,} distinct={distinct:,}", "no duplicate event ids")


def check_no_null_keys(spark) -> CheckResult:
    """关键列非空 / key columns are never null."""
    ev = _read(spark, "silver/events")
    bad = ev.filter(F.col("event_id").isNull() | F.col("user_id").isNull()
                    | F.col("session_id").isNull() | F.col("event_ts").isNull()).count()
    return CheckResult("no_null_keys", "silver", "error", bad == 0,
                       f"null-key rows={bad}", "0 null-key rows")


def check_ts_in_window(spark) -> CheckResult:
    """时间戳都落在业务窗口内 / timestamps inside the business window."""
    ev = _read(spark, "silver/events")
    lo, hi = ev.agg(F.min("event_date"), F.max("event_date")).collect()[0]
    ok = str(lo) >= str(config.START_DATE)
    return CheckResult("ts_in_window", "silver", "error", ok,
                       f"range=[{lo}, {hi}]", f"min ≥ {config.START_DATE}")


def check_session_gap_rule(spark) -> CheckResult:
    """会话化自洽: 同会话相邻事件间隔 ≤30min, 相邻会话间隔 >30min。
    Sessionization self-consistency: intra-gap ≤30min, inter-gap >30min."""
    from pyspark.sql.window import Window
    ev = _read(spark, "silver/events")
    w = Window.partitionBy("user_id").orderBy("event_ts", "event_id")
    gaps = (ev.withColumn("prev_ts", F.lag(F.col("event_ts").cast("double")).over(w))
              .withColumn("prev_sess", F.lag("session_id").over(w))
              .withColumn("gap", F.col("event_ts").cast("double") - F.col("prev_ts"))
              .filter(F.col("prev_ts").isNotNull()))
    # 违规 = 同会话却隔了 >30min, 或跨会话却 ≤30min / violations of either direction
    bad = gaps.filter(
        ((F.col("session_id") == F.col("prev_sess")) & (F.col("gap") > 1800))
        | ((F.col("session_id") != F.col("prev_sess")) & (F.col("gap") <= 1800))
    ).count()
    return CheckResult("session_gap_rule", "silver", "error", bad == 0,
                       f"violations={bad}", "30-min rule holds in both directions")


def check_funnel_monotonic(spark) -> CheckResult:
    """漏斗单调: 每天 sessions ≥ 商品页 ≥ 加购 ≥ 结账 ≥ 支付 / funnel is monotone."""
    f = _read(spark, "gold/funnel_daily")
    bad = f.filter(~((F.col("sessions") >= F.col("product_views"))
                     & (F.col("product_views") >= F.col("carts"))
                     & (F.col("carts") >= F.col("checkouts"))
                     & (F.col("checkouts") >= F.col("purchases")))).count()
    return CheckResult("funnel_monotonic", "gold", "error", bad == 0,
                       f"non-monotone days={bad}", "0 non-monotone days")


def check_gmv_reconciles(spark) -> CheckResult:
    """GMV 对账: 订单表合计 == 日 KPI 合计 / GMV agrees across tables."""
    gmv_orders = _read(spark, "silver/orders").agg(F.sum("revenue")).collect()[0][0] or 0
    gmv_kpis = _read(spark, "gold/daily_kpis").agg(F.sum("gmv")).collect()[0][0] or 0
    ok = abs(gmv_orders - gmv_kpis) < 0.01                                 # 浮点求和容差 1 分钱
    return CheckResult("gmv_reconciles", "silver↔gold", "error", ok,
                       f"orders={gmv_orders:,.2f} kpis={gmv_kpis:,.2f}", "|Δ| < $0.01")


def check_referential_products(spark) -> CheckResult:
    """引用完整性: 事件里的 product_id 都在商品维表 / product FK integrity."""
    ev = _read(spark, "silver/events").filter(F.col("product_id").isNotNull())
    dims = spark.read.option("header", True).csv(f"{config.RAW_DIMS}/products.csv")
    orphans = ev.join(dims.select("product_id"), "product_id", "left_anti").count()
    return CheckResult("product_fk", "silver", "error", orphans == 0,
                       f"orphan refs={orphans}", "0 orphan product references")


def check_cvr_band(spark) -> CheckResult:
    """CVR 落在电商合理带宽(粗粒度烟雾报警) / CVR inside a sane e-commerce band."""
    k = _read(spark, "gold/daily_kpis").agg(
        (F.sum("conversions") / F.sum("sessions")).alias("cvr")).collect()[0]["cvr"]
    ok = 0.005 <= k <= 0.08
    return CheckResult("cvr_band", "gold", "warn", ok, f"cvr={k:.4f}", "0.5% ≤ CVR ≤ 8%")


ALL_CHECKS: list[Callable] = [
    check_row_accounting, check_event_id_unique, check_no_null_keys,
    check_ts_in_window, check_session_gap_rule, check_funnel_monotonic,
    check_gmv_reconciles, check_referential_products, check_cvr_band,
]


def run_quality(spark: SparkSession) -> dict:
    """跑全部校验并出报告 / run every check, emit the report."""
    t0 = time.time()
    results = [c(spark) for c in ALL_CHECKS]
    n_fail_err = sum(1 for r in results if not r.passed and r.severity == "error")

    report = {
        "passed": n_fail_err == 0,
        "checks": [r.__dict__ for r in results],
        "seconds": round(time.time() - t0, 1),
    }
    config.REPORTS_DIR.mkdir(exist_ok=True)
    (config.REPORTS_DIR / "dq_report.json").write_text(json.dumps(report, indent=2))
    # 人读版 / human-readable twin
    lines = ["# Data Quality Report / 数据质量报告", "",
             "| check | layer | severity | status | observed |", "|---|---|---|---|---|"]
    for r in results:
        lines.append(f"| {r.name} | {r.layer} | {r.severity} | "
                     f"{'✅' if r.passed else '❌'} | {r.observed} |")
    (config.REPORTS_DIR / "dq_report.md").write_text("\n".join(lines) + "\n")

    for r in results:
        print(f"  {'✅' if r.passed else '❌'} [{r.severity:5}] {r.name}: {r.observed}")
    io_utils.record_metrics("quality", {"failed_errors": n_fail_err,
                                        "seconds": report["seconds"]})
    if n_fail_err:
        raise SystemExit(f"data quality FAILED: {n_fail_err} error-severity checks")
    return report
