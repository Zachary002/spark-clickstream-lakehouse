"""Gold 集市测试：微型 silver 表 → 精确断言集市数字。
Gold mart tests: micro silver tables in, exact mart numbers out.
"""

from datetime import date, datetime

import pytest
from pyspark.sql import functions as F

from lakehouse import config, gold, io_utils


@pytest.fixture(scope="module")
def mini_lake(spark):
    """铺一层手工 silver 数据 / lay down a hand-crafted silver layer.

    3 个用户 2 天: u1 买过(阶段5), u2 加购未买(阶段3), u3 只逛(阶段1)。
    3 users over 2 days: u1 bought (stage 5), u2 carted (3), u3 browsed (1).
    """
    sess = spark.createDataFrame(
        [
            ("u1-s0001", "u1", datetime(2026, 5, 1, 10, 0), datetime(2026, 5, 1, 10, 20),
             8, 3, 5, 120.0, "mobile", "email", "email", "2026-05-01", 1200.0,
             date(2026, 5, 1), 1, 0, 1),
            ("u2-s0001", "u2", datetime(2026, 5, 1, 11, 0), datetime(2026, 5, 1, 11, 5),
             5, 2, 3, None, "desktop", "organic", "organic", "2026-04-01", 300.0,
             date(2026, 5, 1), 0, 0, 0),
            ("u3-s0001", "u3", datetime(2026, 5, 2, 9, 0), datetime(2026, 5, 2, 9, 0),
             1, 1, 1, None, "mobile", "display", "display", "2026-05-02", 0.0,
             date(2026, 5, 2), 0, 1, 1),
            ("u1-s0002", "u1", datetime(2026, 5, 8, 10, 0), datetime(2026, 5, 8, 10, 9),
             4, 2, 2, None, "mobile", "email", "email", "2026-05-01", 540.0,
             date(2026, 5, 8), 0, 0, 0),
        ],
        "session_id string, user_id string, session_start timestamp, session_end timestamp, "
        "n_events long, n_page_views long, max_stage int, revenue double, device string, "
        "channel string, acquisition_channel string, signup_date string, duration_s double, "
        "event_date date, converted int, bounced int, is_new_user int",
    )
    orders = spark.createDataFrame(
        [("o1", "u1", "u1-s0001", datetime(2026, 5, 1, 10, 18), date(2026, 5, 1),
          120.0, 2, "delayed", "email", "mobile", "email")],
        "order_id string, user_id string, session_id string, event_ts timestamp, "
        "event_date date, revenue double, order_items long, delivery_status string, "
        "channel string, device string, acquisition_channel string",
    )
    io_utils.write_table(sess, f"{config.SILVER}/sessions", partition_by=["event_date"])
    io_utils.write_table(orders, f"{config.SILVER}/orders", partition_by=["event_date"])
    return True


def test_daily_kpis_exact(spark, mini_lake):
    gold.build_daily_kpis(spark)
    k = {str(r["event_date"]): r
         for r in io_utils.read_table(spark, f"{config.GOLD}/daily_kpis").collect()}
    d1 = k["2026-05-01"]
    assert d1["dau"] == 2 and d1["sessions"] == 2
    assert d1["conversions"] == 1 and abs(d1["cvr"] - 0.5) < 1e-9
    assert abs(d1["gmv"] - 120.0) < 1e-9
    assert k["2026-05-02"]["bounce_rate"] == 1.0                          # u3 单事件跳出


def test_funnel_monotone_and_exact(spark, mini_lake):
    gold.build_funnel(spark)
    f = {str(r["event_date"]): r
         for r in io_utils.read_table(spark, f"{config.GOLD}/funnel_daily").collect()}
    d1 = f["2026-05-01"]
    # u1 到阶段5, u2 到阶段3 ⇒ 商品页 2 人、加购 2 人、结账 1 人、支付 1 人
    assert (d1["sessions"], d1["product_views"], d1["carts"],
            d1["checkouts"], d1["purchases"]) == (2, 2, 2, 1, 1)


def test_retention_week0_equals_cohort(spark, mini_lake):
    gold.build_retention(spark)
    ret = io_utils.read_table(spark, f"{config.GOLD}/retention_cohorts").collect()
    week0 = [r for r in ret if r["week_number"] == 0]
    for r in week0:
        assert r["retained"] == r["cohort_size"]                          # 第 0 周恒等于基数
        assert abs(r["retention_rate"] - 1.0) < 1e-9
    # u1 注册于 5-01 那周, 5-08 再访 → 第 1 周留存 1 人 / u1 returns in week 1
    w1 = [r for r in ret if r["week_number"] == 1]
    assert len(w1) == 1 and w1[0]["retained"] == 1


def test_rfm_single_buyer(spark, mini_lake):
    gold.build_rfm(spark)
    rfm = io_utils.read_table(spark, f"{config.GOLD}/rfm_segments").collect()
    assert len(rfm) == 1                                                   # 只有 u1 买过
    r = rfm[0]
    assert r["user_id"] == "u1" and r["frequency"] == 1
    assert abs(r["monetary"] - 120.0) < 1e-9
