"""流失特征工程测试：钉死标签定义与防泄漏边界。
Churn feature tests: pin the label definition and the leakage boundary.
"""

from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from lakehouse import config, io_utils
from lakehouse.churn_model import build_features


@pytest.fixture(scope="module")
def churn_lake(spark):
    """30 天窗口: u_stay 全程活跃; u_churn 只在前期活跃; u_late 只在标签窗活跃。
    30-day window: u_stay active throughout; u_churn early only; u_late only
    inside the label window (→ excluded from the population)."""
    def sess(uid, day_off, sid, stage=1, rev=None):
        d = date(2026, 5, 1) + timedelta(days=day_off)
        t = datetime(d.year, d.month, d.day, 12, 0)
        return (f"{uid}-s{sid:04d}", uid, t, t, 3, 2, stage, rev, "mobile",
                "organic", "organic", "2026-04-01", 60.0, d, int(stage == 5),
                0, 0)

    rows = ([sess("u_stay", o, i + 1) for i, o in enumerate([0, 5, 10, 20, 28])]
            + [sess("u_churn", o, i + 1, stage=5 if o == 2 else 1,
                    rev=50.0 if o == 2 else None) for i, o in enumerate([0, 2, 6])]
            + [sess("u_late", 27, 1)])
    schema = ("session_id string, user_id string, session_start timestamp, "
              "session_end timestamp, n_events long, n_page_views long, max_stage int, "
              "revenue double, device string, channel string, acquisition_channel string, "
              "signup_date string, duration_s double, event_date date, converted int, "
              "bounced int, is_new_user int")
    io_utils.write_table(spark.createDataFrame(rows, schema),
                         f"{config.SILVER}/sessions", partition_by=["event_date"])

    orders = [("o1", "u_churn", "u_churn-s0002", datetime(2026, 5, 3, 12, 0),
               date(2026, 5, 3), 50.0, 1, "delayed", "organic", "mobile", "organic")]
    io_utils.write_table(
        spark.createDataFrame(orders,
                              "order_id string, user_id string, session_id string, "
                              "event_ts timestamp, event_date date, revenue double, "
                              "order_items long, delivery_status string, channel string, "
                              "device string, acquisition_channel string"),
        f"{config.SILVER}/orders", partition_by=["event_date"])
    return True


def test_label_definition(spark, churn_lake):
    """标签窗有会话 → 0; 无会话 → 1 / active in label window → 0, silent → 1."""
    feats, feature_end = build_features(spark)
    got = {r["user_id"]: r for r in feats.collect()}
    # 窗口 29 天 → label_days = min(15, 29//3)=9 → feature_end = 5/20
    assert feature_end == "2026-05-20"
    assert got["u_stay"]["churned"] == 0                                   # 5/21 后仍活跃(28日)
    assert got["u_churn"]["churned"] == 1                                  # 5/6 之后消失


def test_population_excludes_label_only_users(spark, churn_lake):
    """特征窗零活跃的用户不进样本(没有可用特征) / users with no feature-window
    activity are out of the population."""
    feats, _ = build_features(spark)
    assert "u_late" not in {r["user_id"] for r in feats.collect()}


def test_no_leakage_from_label_window(spark, churn_lake):
    """泄漏红线: feature_end(5-20) 之后的会话一条都不能进特征。
    leakage red line: nothing after feature_end (5-20) may enter features.

    u_stay 的 5 次会话在 5-01/06/11/21/29 — 后两次落在标签窗,
    frequency 必须是 3(边界日 5-21 恰好被切, off-by-one 哨兵)。
    u_stay's five sessions: 05-01/06/11/21/29 — the last two sit in the label
    window, so frequency must be 3 (05-21 guards the off-by-one boundary)."""
    feats, _ = build_features(spark)
    got = {r["user_id"]: r for r in feats.collect()}
    assert got["u_stay"]["frequency"] == 3
    assert got["u_churn"]["delivery_delayed"] == 1                        # 特征窗内的延迟经历保留


def test_monetary_only_counts_feature_window(spark, churn_lake):
    feats, _ = build_features(spark)
    got = {r["user_id"]: r for r in feats.collect()}
    assert abs(got["u_churn"]["monetary"] - 50.0) < 1e-9
    assert abs(got["u_stay"]["monetary"]) < 1e-9                          # 从未购买 → 0
