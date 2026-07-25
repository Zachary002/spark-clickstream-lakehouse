"""真值注入的电商点击流生成器 / Truth-injected e-commerce clickstream generator.

设计哲学（与 ab-testing-lab 一致）：**每个下游分析都要能"对答案"**。
生成器把全部业务真相（各渠道转化率、周末效应、闪购、爬虫、重复/迟到/损坏
数据、履约延迟对流失的因果效应）作为已知常数注入，并把实现值写进
``_truth/truth.json``。流水线与模型若正确，就必须恢复这些数字。
Design philosophy (same as ab-testing-lab): **every downstream analysis must
be checkable against an answer key**. All business truths (per-channel CVR,
weekend lift, a flash sale, bots, duplicate/late/corrupt records, the causal
effect of delayed deliveries on churn) are injected as known constants and the
realized values are written to ``_truth/truth.json``. A correct pipeline and
model must recover them.

产出 / Outputs
    raw/events/ingest_date=*/part-0000.json.gz   原始日志(含脏数据) / raw logs, dirt included
    raw/dims/users.csv, products.csv             维表 / dimension tables
    raw/_truth/truth.json, users_oracle.parquet  答案卡(流水线禁读) / answer key (pipeline must NOT read)

脏数据模拟真实采集链路 / The dirt mirrors real collection pipelines:
    - at-least-once 投递 → ~1.8% 事件重复(同 event_id 再次出现)
    - 设备离线补传   → ~4% 事件迟到 1-2 天(ingest_date > event_date)
    - 序列化故障     → ~0.15% 行损坏(截断 JSON / 类型污染)
    - 爬虫流量       → ~2.5% 会话来自爬虫账号(UA 可识别, 永不购买)
"""

from __future__ import annotations

import argparse
import gzip
import json
import re
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

# 匹配 JSON 行里的时间戳值, 供损坏注入用 / matches the ts value inside a JSON line
_TS_RE = re.compile(r'"event_ts":"[^"]*"')

from lakehouse import config

# ══════════════════════════════════════════════════════════ 注入真值 / TRUTHS
# 渠道: (获客占比, 结账阶段乘数, 支付阶段乘数, 流失风险乘数)
# channel: (acquisition mix, checkout-stage mult, payment-stage mult, churn-hazard mult)
CHANNELS = ["organic", "paid_search", "social", "display", "email"]
CH_MIX = np.array([0.35, 0.22, 0.18, 0.15, 0.10])
CH_M1 = {"organic": 1.05, "paid_search": 1.00, "social": 0.90, "display": 0.72, "email": 1.13}
CH_M2 = {"organic": 1.06, "paid_search": 1.00, "social": 0.91, "display": 0.76, "email": 1.15}
CH_CHURN = {"organic": 0.90, "paid_search": 1.10, "social": 1.20, "display": 1.60, "email": 0.70}
# 回访会话的渠道分布(偏 organic/email, 老用户不再点广告) / revisit-session channel mix
SESSION_MIX = np.array([0.52, 0.12, 0.10, 0.06, 0.20])

# 漏斗基础概率链: view→product→cart→checkout→purchase
# base funnel chain; 设计目标: 整体会话转化率 ≈2.8% / targets ~2.8% overall session CVR
P_PRODUCT, P_CART, P_CHECKOUT, P_PURCHASE = 0.46, 0.30, 0.36, 0.70

# 设备: (占比, 结账乘数, 支付乘数) — 移动端结账摩擦是注入的分析结论之一
# device: (share, checkout mult, payment mult) — mobile checkout friction is an injected insight
DEVICES = ["mobile", "desktop", "tablet"]
DEV_MIX = np.array([0.62, 0.30, 0.08])
DEV_M1 = {"mobile": 0.88, "desktop": 1.00, "tablet": 0.95}
DEV_M2 = {"mobile": 0.85, "desktop": 1.00, "tablet": 0.93}

WEEKEND_LIFT = 1.18            # 周末会话量 +18% / weekend session volume
FLASH_DATE = date(2026, 6, 18) # 闪购日 / flash-sale day
FLASH_SESS = 1.90              # 闪购会话量 ×1.9 / flash traffic
FLASH_FUNNEL = {"product": 1.06, "cart": 1.10, "checkout": 1.45}  # 各阶段提升 / stage lifts
FLASH_DISCOUNT = 0.88          # 客单价 -12%(折扣) / AOV -12% via discounts

DUP_RATE = 0.018               # at-least-once 重复率 / duplicate rate
LATE_RATE = 0.04               # 迟到事件占比 / late-arrival rate
CORRUPT_RATE = 0.0015          # 损坏行占比 / corrupt-line rate
BOT_SESS_RATE = 1.25           # 每爬虫账号日均会话 / bot sessions per bot per day

DELIVERY_DELAY_RATE = 0.12     # 订单履约延迟率 / order delayed-delivery rate
DELAY_ENGAGE_MULT = 0.60       # 延迟后会话率 ×0.6 / post-delay engagement mult
DELAY_CHURN_MULT = 2.30        # 延迟后流失风险 ×2.3 (churn 模型要找回的因果效应)
                               # post-delay churn hazard ×2.3 (the causal effect the model must recover)
BASE_HAZARD = 0.0038           # 基础日流失风险 / base daily churn hazard
LOWENG_CHURN_MULT = 1.45       # 低活跃(λ 底 25%)流失乘数 / low-engagement churn mult

COUNTRIES = ["US", "GB", "DE", "IN", "CN", "BR", "FR", "JP"]
COUNTRY_MIX = np.array([0.36, 0.12, 0.10, 0.14, 0.08, 0.07, 0.07, 0.06])
CATEGORIES = ["electronics", "fashion", "home", "beauty", "sports", "toys", "books", "grocery"]
CAT_MIX = np.array([0.22, 0.20, 0.14, 0.12, 0.10, 0.08, 0.07, 0.07])
CAT_PRICE_MU = {"electronics": 5.2, "fashion": 3.9, "home": 4.3, "beauty": 3.4,
                "sports": 4.1, "toys": 3.6, "books": 2.9, "grocery": 2.6}  # lognormal μ

UA_POOL = {
    "mobile": ["Mozilla/5.0 (iPhone; CPU iPhone OS 18_5)", "Mozilla/5.0 (Linux; Android 15; Pixel 9)"],
    "desktop": ["Mozilla/5.0 (Macintosh; Intel Mac OS X 14_7)", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"],
    "tablet": ["Mozilla/5.0 (iPad; CPU OS 18_5)"],
}
BOT_UA = "StatsCrawler/2.1 (+https://stats.example.com/bot)"
REFERRERS = {
    "organic": ["https://www.google.com/", "https://www.bing.com/", None],
    "paid_search": ["https://www.google.com/aclk", "https://www.bing.com/aclick"],
    "social": ["https://www.instagram.com/", "https://www.facebook.com/", "https://www.tiktok.com/"],
    "display": ["https://ad.doubleclick.net/"],
    "email": [None],  # 邮件客户端通常不带 referrer / mail clients rarely pass one
}


# ════════════════════════════════════════════════════════ 维表 / dimensions
def _make_products(rng: np.random.Generator, scale: config.Scale) -> pd.DataFrame:
    """商品维表 + Zipf 人气权重 / product dim + Zipf popularity weights."""
    n = scale.n_products
    cat = rng.choice(len(CATEGORIES), size=n, p=CAT_MIX)                  # 类目按占比分配
    mu = np.array([CAT_PRICE_MU[CATEGORIES[c]] for c in cat])             # 类目定价中心
    price = np.round(np.exp(rng.normal(mu, 0.55)), 2).clip(1.99, 4999)    # lognormal 价格, 截尾防离谱
    # 人气 = 类目占比 × 类目内 Zipf(热销头部集中) / popularity = cat share × within-cat Zipf
    pop = np.zeros(n)
    for c in range(len(CATEGORIES)):
        idx = np.where(cat == c)[0]
        ranks = rng.permutation(len(idx)) + 1                             # 类目内随机排名
        pop[idx] = CAT_MIX[c] * (1.0 / ranks**0.9)                        # Zipf 指数 0.9
    pop /= pop.sum()                                                      # 归一化成抽样概率
    return pd.DataFrame({
        "product_id": [f"p{i:05d}" for i in range(n)],
        "category": [CATEGORIES[c] for c in cat],
        "price": price,
        "_pop": pop,                                                      # 私有列, 不落盘公开维表
    })


def _make_users(rng: np.random.Generator, scale: config.Scale) -> pd.DataFrame:
    """用户维表 + 私有(oracle)行为参数 / user dim + private behavioral params.

    公开列进 users.csv；下划线列(λ、流失日等)只进 _truth，流水线不可见。
    Public columns go to users.csv; underscore columns (λ, churn day, …) exist
    only in _truth and are invisible to the pipeline.
    """
    n = scale.n_users
    # 60% 存量用户(窗口前 180 天注册), 40% 窗口内新增(留存分析的 cohort 来源)
    # 60% pre-window signups (prior 180d), 40% during the window (cohort fodder)
    n_old = int(n * 0.6)
    old_off = -rng.integers(1, 181, size=n_old)                            # 窗口前偏移(天)
    new_off = rng.integers(0, scale.n_days, size=n - n_old)                # 窗口内第几天注册
    signup_off = np.concatenate([old_off, new_off])
    rng.shuffle(signup_off)
    # 参与度 λ: lognormal 长尾 — 少数重度用户贡献大量会话 / lognormal engagement, heavy tail
    lam = np.exp(rng.normal(np.log(0.075), 0.9, size=n)).clip(0.004, 0.7)
    return pd.DataFrame({
        "user_id": [f"u{i:06d}" for i in range(n)],
        "signup_date": [(config.START_DATE + timedelta(days=int(o))).isoformat() for o in signup_off],
        "acquisition_channel": rng.choice(CHANNELS, size=n, p=CH_MIX),
        "country": rng.choice(COUNTRIES, size=n, p=COUNTRY_MIX),
        "_signup_off": signup_off,          # 注册日偏移 / signup day offset
        "_lam": lam,                        # 日会话率 λ / daily session rate
        "_device_pref": rng.choice(DEVICES, size=n, p=DEV_MIX),
        "_churn_day": np.full(n, 10**9),    # 流失日(oracle), 初始=永不 / churn day, init=never
        "_delay_day": np.full(n, 10**9),    # 首次遭遇延迟履约的日子 / first delayed-delivery day
    })


# ══════════════════════════════════════════════ 单日会话生成 / daily sessions
def _day_sessions(rng, users: pd.DataFrame, t: int, day: date, scale) -> pd.DataFrame:
    """生成第 t 天的全部会话(人类+爬虫) / all sessions (human + bot) for day t."""
    wf = WEEKEND_LIFT if day.weekday() >= 5 else 1.0                       # 周末流量抬升
    ff = FLASH_SESS if day == FLASH_DATE else 1.0                          # 闪购流量抬升

    # -- 人类 / humans --------------------------------------------------------
    alive = (users["_signup_off"].to_numpy() <= t) & (users["_churn_day"].to_numpy() > t)
    lam = users["_lam"].to_numpy() * wf * ff
    lam = np.where(users["_delay_day"].to_numpy() < t, lam * DELAY_ENGAGE_MULT, lam)  # 延迟履约后热情下降
    n_sess = np.where(alive, rng.poisson(lam), 0).clip(max=4)              # 日会话数, 截到 4 防超人
    n_sess = np.where(alive & (users["_signup_off"].to_numpy() == t),      # 注册当天必有首访
                      np.maximum(n_sess, 1), n_sess)

    idx = np.repeat(np.arange(len(users)), n_sess)                         # 每会话一行: 展开用户索引
    k = np.concatenate([np.arange(c) for c in n_sess[n_sess > 0]]) if idx.size else np.array([], int)
    n_h = idx.size

    # 会话开始时刻: 双峰日内曲线(午休/晚间) + 同用户多会话强制拉开间隔
    # start-of-session: bimodal diurnal curve + forced spacing for multi-session users
    peak = rng.random(n_h) < 0.55
    base = np.where(peak, rng.normal(13.5, 2.2, n_h), rng.normal(20.2, 1.6, n_h)).clip(6.5, 22.9)
    start_s = (base * 3600 + k * (170 * 60 + rng.uniform(0, 150 * 60, n_h))).clip(max=23.4 * 3600)

    # 渠道: 72% 沿用获客渠道, 28% 回访渠道分布 / 72% acquisition channel, 28% revisit mix
    keep = rng.random(n_h) < 0.72
    ch = np.where(keep, users["acquisition_channel"].to_numpy()[idx],
                  rng.choice(CHANNELS, size=n_h, p=SESSION_MIX))
    # 设备: 85% 用户偏好设备 / 85% preferred device
    keep_d = rng.random(n_h) < 0.85
    dev = np.where(keep_d, users["_device_pref"].to_numpy()[idx],
                   rng.choice(DEVICES, size=n_h, p=DEV_MIX))

    human = pd.DataFrame({
        "uidx": idx, "user_id": users["user_id"].to_numpy()[idx],
        "start_s": start_s, "channel": ch, "device": dev,
        "country": users["country"].to_numpy()[idx], "is_bot": False,
    })

    # -- 爬虫 / bots ----------------------------------------------------------
    n_bot_sess = rng.poisson(BOT_SESS_RATE * wf * ff, size=scale.n_bots)
    bidx = np.repeat(np.arange(scale.n_bots), n_bot_sess)
    bots = pd.DataFrame({
        "uidx": -1, "user_id": [f"bot{i:04d}" for i in bidx],
        "start_s": rng.uniform(0, 86000, size=bidx.size),                  # 爬虫全天无休
        "channel": "organic",                                              # 伪装自然流量 / disguised as organic
        "device": "desktop", "country": rng.choice(COUNTRIES, size=bidx.size), "is_bot": True,
    })
    return pd.concat([human, bots], ignore_index=True)


# ═══════════════════════════════════════════ 会话→事件 / sessions to events
def _sessions_to_events(rng, sess: pd.DataFrame, products: pd.DataFrame,
                        day: date, day_seq_start: int) -> tuple[pd.DataFrame, dict]:
    """把会话展开成事件序列(漏斗抽样全向量化) / expand sessions into event rows.

    技巧: 先算出每会话各阶段事件数, 用 np.repeat 展开成"事件槽", 再按槽内序号
    与阶段边界比较得到 event_type — 全程无 Python 循环。
    Trick: draw per-stage event counts, np.repeat sessions into "event slots",
    then derive event_type by comparing slot index against stage boundaries —
    zero Python loops.
    """
    n = len(sess)
    flash = day == FLASH_DATE
    is_bot = sess["is_bot"].to_numpy()

    # ---- 漏斗伯努利链(带渠道/设备/闪购乘数) / funnel Bernoulli chain with mults
    m1 = np.array([CH_M1[c] for c in sess["channel"]]) * np.array([DEV_M1[d] for d in sess["device"]])
    m2 = np.array([CH_M2[c] for c in sess["channel"]]) * np.array([DEV_M2[d] for d in sess["device"]])
    f_p = FLASH_FUNNEL["product"] if flash else 1.0
    f_c = FLASH_FUNNEL["cart"] if flash else 1.0
    f_k = FLASH_FUNNEL["checkout"] if flash else 1.0

    reach_prod = (rng.random(n) < P_PRODUCT * f_p) & ~is_bot               # 到达商品页
    reach_cart = reach_prod & (rng.random(n) < P_CART * f_c)               # 加购
    reach_chk = reach_cart & (rng.random(n) < (P_CHECKOUT * f_k * m1).clip(0, 1))  # 进结账
    purchase = reach_chk & (rng.random(n) < (P_PURCHASE * m2).clip(0, 1))  # 支付成功

    # ---- 每阶段事件数 / per-stage event counts
    pv = np.where(is_bot, rng.integers(15, 41, n),                         # 爬虫狂刷页面
                  1 + np.minimum(rng.geometric(0.42, n) - 1, 7))           # 人类 1-8 页, 几何分布
    vi = np.where(reach_prod, 1 + np.minimum(rng.geometric(0.55, n) - 1, 3), 0)
    atc = np.where(reach_cart, rng.choice([1, 2, 3], size=n, p=[0.6, 0.3, 0.1]), 0)
    bck = reach_chk.astype(int)
    pur = purchase.astype(int)
    total = pv + vi + atc + bck + pur                                      # 每会话事件总数

    # ---- 展开成事件槽 / expand to event slots
    sidx = np.repeat(np.arange(n), total)                                  # 事件→会话索引
    # 槽内序号: 全局 cumcount 减去本会话首槽的偏移 / within-session slot index
    slot = np.arange(sidx.size) - np.repeat(np.concatenate([[0], np.cumsum(total)[:-1]]), total)
    b1 = np.repeat(pv, total); b2 = np.repeat(pv + vi, total)              # 阶段边界(重复到槽级)
    b3 = np.repeat(pv + vi + atc, total); b4 = np.repeat(pv + vi + atc + bck, total)
    etype = np.select(
        [slot < b1, slot < b2, slot < b3, slot < b4],
        ["page_view", "view_item", "add_to_cart", "begin_checkout"], default="purchase",
    )

    # ---- 时间戳: 会话起点 + 事件间隔(指数分布)累加 / start + cumsum of exp gaps
    gaps = (4 + rng.exponential(48, size=sidx.size)).clip(max=420)
    gaps = np.where(np.repeat(is_bot, total), rng.exponential(18, size=sidx.size).clip(2, 60), gaps)
    first = np.concatenate([[True], sidx[1:] != sidx[:-1]])                # 每会话首事件标记
    gaps[first] = 0                                                        # 首事件无间隔
    ts_s = np.repeat(sess["start_s"].to_numpy(), total) + _grouped_cumsum(gaps, sidx)
    day_start = datetime(day.year, day.month, day.day)
    event_ts = pd.Series(pd.to_datetime(day_start) + pd.to_timedelta(ts_s, unit="s"))

    # ---- 商品字段: view_item/add_to_cart 按人气抽商品 / popularity-weighted product draws
    prod_mask = np.isin(etype, ["view_item", "add_to_cart"])
    pids = np.full(sidx.size, -1)
    pids[prod_mask] = rng.choice(len(products), size=prod_mask.sum(), p=products["_pop"].to_numpy())
    price_arr = products["price"].to_numpy()
    prices = np.where(pids >= 0, price_arr[pids.clip(min=0)], np.nan)

    # ---- 订单字段: 购物车内商品价格 × 数量, 汇总到 purchase 事件 / order revenue from cart
    atc_mask = etype == "add_to_cart"
    qty = np.where(rng.random(sidx.size) < 0.85, 1, 2)                     # 85% 单件
    line_val = np.where(atc_mask, prices * qty, 0.0)
    cart_val = np.bincount(sidx, weights=np.nan_to_num(line_val), minlength=n)  # 每会话购物车金额
    cart_cnt = np.bincount(sidx, weights=atc_mask.astype(float), minlength=n)
    disc = FLASH_DISCOUNT if flash else 1.0
    pur_mask = etype == "purchase"
    order_rev = np.where(pur_mask, np.round(np.repeat(cart_val, total) * disc, 2), np.nan)
    order_items = np.where(pur_mask, np.repeat(cart_cnt, total), np.nan)
    delayed = rng.random(sidx.size) < DELIVERY_DELAY_RATE                  # 12% 订单履约延迟
    dstatus = np.where(pur_mask, np.where(delayed, "delayed", "on_time"), None)

    # ---- 上下文字段(按设备/渠道分桶抽样, 避免逐事件 Python 循环)
    # context fields (bucketed draws per device/channel — no per-event Python loop)
    bot_rep = np.repeat(is_bot, total)
    dev_rep = np.repeat(sess["device"].to_numpy(), total)
    ch_rep = np.repeat(sess["channel"].to_numpy(), total)
    ua = np.empty(sidx.size, dtype=object)
    for d, pool in UA_POOL.items():                                        # 每种设备一次向量化抽样
        m = (dev_rep == d) & ~bot_rep
        ua[m] = np.array(pool, dtype=object)[rng.integers(0, len(pool), m.sum())]
    ua[bot_rep] = BOT_UA                                                   # 爬虫 UA 可识别
    ref = np.empty(sidx.size, dtype=object)
    for c, pool in REFERRERS.items():                                      # 每种渠道一次向量化抽样
        m = ch_rep == c
        ref[m] = np.array(pool, dtype=object)[rng.integers(0, len(pool), m.sum())]
    ref[rng.random(sidx.size) < 0.012] = None                              # ~1.2% referrer 缺失
    geo = np.repeat(sess["country"].to_numpy(), total).astype(object)
    geo[rng.random(sidx.size) < 0.01] = None                               # ~1% 地理缺失

    seq = day_seq_start + np.arange(sidx.size)                             # 全天事件序号(保证唯一)
    ev = pd.DataFrame({
        "event_id": _make_ids(rng, day, seq),
        "event_type": etype,
        "event_ts": event_ts.dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
        "user_id": np.repeat(sess["user_id"].to_numpy(), total),
        "device": np.repeat(sess["device"].to_numpy(), total),
        "channel": np.repeat(sess["channel"].to_numpy(), total),
        "referrer": ref,
        "geo_country": geo,
        "user_agent": ua,
        "product_id": np.where(pids >= 0, pd.Series(pids).map(lambda i: f"p{i:05d}" if i >= 0 else None), None),
        "category": np.where(pids >= 0, products["category"].to_numpy()[pids.clip(min=0)], None),
        "price": np.round(prices, 2),
        "order_id": np.where(pur_mask, pd.Series(seq).map(lambda s: f"o{day:%Y%m%d}-{s:07d}"), None),
        "order_revenue": order_rev,
        "order_items": pd.array(order_items, dtype="Float64").astype("Int64"),  # 整数或 null, 避免 2.0
        "delivery_status": dstatus,
        "_sidx": sidx,                                                     # 私有: 会话索引(算真值用)
    })

    # 会话级统计返回给真值卡 / session-level stats for the truth card
    stats = {
        "sessions_human": int((~is_bot).sum()), "sessions_bot": int(is_bot.sum()),
        "purchases": int(purchase.sum()), "revenue": float(np.round((cart_val * disc)[purchase].sum(), 2)),
        "by_channel": pd.DataFrame({"channel": sess["channel"], "human": ~is_bot,
                                    "purchase": purchase})
                        .query("human").groupby("channel", observed=True)["purchase"]
                        .agg(["count", "sum"]).to_dict("index"),
        "delayed_orders": int((delayed & pur_mask).sum()),
    }
    return ev, stats


def _grouped_cumsum(x: np.ndarray, g: np.ndarray) -> np.ndarray:
    """按组累加(组必须连续排列) / cumsum within contiguous groups.

    全局 cumsum 减去"本组起点前的累计值"即组内 cumsum — O(n) 无循环。
    global cumsum minus the running total before each group's first row.
    """
    cs = np.cumsum(x)
    first = np.concatenate([[True], g[1:] != g[:-1]])                      # 组首标记
    base = np.where(first, cs - x, 0)                                      # 组首前的累计值
    return cs - np.maximum.accumulate(np.where(first, base, -np.inf))      # 广播回整组


def _make_ids(rng, day: date, seq: np.ndarray) -> pd.Series:
    """事件 ID: 日期-序号-随机段, 天内序号保证唯一 / unique-by-construction event ids."""
    rand = rng.integers(0, 16**8, size=seq.size)
    return pd.Series([f"{day:%Y%m%d}-{s:07d}-{r:08x}" for s, r in zip(seq, rand)])


# ═══════════════════════════════════════ 采集链路的脏数据 / ingestion dirt
def _apply_ingest(rng, ev: pd.DataFrame) -> pd.DataFrame:
    """给事件加投递延迟 → 得到 ingest_date(迟到事件跨天) / add delivery lag."""
    n = len(ev)
    late = rng.random(n) < LATE_RATE                                       # 4% 设备离线补传
    lag = np.where(late, rng.uniform(8 * 3600, 40 * 3600, n),              # 迟到: 8-40 小时
                   rng.exponential(45, n).clip(1, 600))                    # 正常: 秒级
    ing = pd.to_datetime(ev["event_ts"]) + pd.to_timedelta(lag, unit="s")
    ev = ev.copy()
    ev["ingest_date"] = ing.dt.date.astype(str)                            # 落盘分区键 / partition key
    return ev


def _inject_duplicates(rng, ev: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """at-least-once: 抽 1.8% 事件原样重发(同 event_id) / resend 1.8% verbatim."""
    dup = ev.sample(frac=DUP_RATE, random_state=int(rng.integers(2**31)))
    return pd.concat([ev, dup], ignore_index=True), len(dup)


def _corrupt_lines(rng, lines: list[str]) -> tuple[list[str], int]:
    """损坏 0.15% 的行 / corrupt 0.15% of lines.

    两种真实故障形态: 60% 截断(JSON 解析层失败, 进 _corrupt_record);
    40% 时间戳污染(JSON 合法但语义非法, 在 bronze 的 cast 校验层被捕获)。
    Two realistic failure modes: 60% truncation (fails at JSON parse) and
    40% timestamp pollution (valid JSON, caught by bronze's cast validation).
    """
    n_bad = int(len(lines) * CORRUPT_RATE)
    if n_bad == 0:
        return lines, 0
    bad_idx = rng.choice(len(lines), size=n_bad, replace=False)
    for i in bad_idx:
        if rng.random() < 0.6:
            cut = int(len(lines[i]) * rng.uniform(0.3, 0.8))               # 模拟写入中断 / truncated write
            lines[i] = lines[i][:cut]
        else:                                                              # 时钟故障产生的非法时间戳
            lines[i] = _TS_RE.sub('"event_ts":"corrupted-clock"', lines[i], count=1)
    return lines, n_bad


# ══════════════════════════════════════════════════════ 主流程 / main loop
def generate(scale_name: str = "full", seed: int = 42, data_root: str | None = None) -> dict:
    """生成全部原始数据与真值卡 / generate all raw data + the truth card."""
    t0 = time.time()
    scale = config.SCALES[scale_name]
    root = Path(data_root or config.DATA_ROOT)
    ev_dir, dim_dir, truth_dir = root / "raw/events", root / "raw/dims", root / "raw/_truth"
    for d in (ev_dir, dim_dir, truth_dir):
        d.mkdir(parents=True, exist_ok=True)

    master = np.random.default_rng(seed)
    users = _make_users(master, scale)
    products = _make_products(master, scale)
    lam_q25 = float(np.quantile(users["_lam"], 0.25))                      # 低活跃阈值 / low-engagement cut

    buffer: dict[str, list] = {}                                           # ingest_date → 待写事件
    daily, ch_acc = [], {c: [0, 0] for c in CHANNELS}                      # 真值累加器 / truth accumulators
    tot = {"events_human": 0, "events_bot": 0, "dups": 0, "late": 0, "corrupt": 0,
           "orders": 0, "revenue": 0.0, "delayed_orders": 0}

    for t in range(scale.n_days):
        day = config.START_DATE + timedelta(days=t)
        rng = np.random.default_rng([seed, t])                             # 每日独立子流, 可复现
        sess = _day_sessions(rng, users, t, day, scale)
        ev, st = _sessions_to_events(rng, sess, products, day, day_seq_start=0)

        # -- 真值: 履约延迟暴露(影响后续行为) / record first delayed-delivery exposure
        delayed_users = ev.loc[(ev["delivery_status"] == "delayed"), "user_id"].unique()
        du = users["user_id"].isin(delayed_users).to_numpy() & (users["_delay_day"].to_numpy() > 10**8)
        users.loc[du, "_delay_day"] = t

        # -- 真值: 日终流失抽签 / end-of-day churn draw
        alive = (users["_signup_off"].to_numpy() <= t) & (users["_churn_day"].to_numpy() > t)
        hz = BASE_HAZARD \
            * np.array([CH_CHURN[c] for c in users["acquisition_channel"]]) \
            * np.where(users["_lam"].to_numpy() < lam_q25, LOWENG_CHURN_MULT, 1.0) \
            * np.where(users["_delay_day"].to_numpy() <= t, DELAY_CHURN_MULT, 1.0)
        churn_now = alive & (master.random(len(users)) < hz)
        users.loc[churn_now, "_churn_day"] = t

        # -- 累加真值(必须在注入重复之前数, 否则人类/爬虫计数被污染)
        # -- accumulate truths BEFORE dup injection, else human/bot counts get polluted
        is_bot_ev = ev["user_id"].str.startswith("bot")
        tot["events_human"] += int((~is_bot_ev).sum())
        tot["events_bot"] += int(is_bot_ev.sum())

        # -- 脏数据注入 / dirt injection
        ev = ev.drop(columns=["_sidx"])
        ev, n_dup = _inject_duplicates(rng, ev)
        ev = _apply_ingest(rng, ev)
        for ing_date, grp in ev.groupby("ingest_date", observed=True):
            buffer.setdefault(str(ing_date), []).append(grp.drop(columns=["ingest_date"]))
        tot["late"] += int((ev["ingest_date"] > str(day)).sum())

        # -- 落盘: 今天的 ingest 分区已完整(迟到只会往后) / flush today's complete partition
        n_corrupt = _flush(rng, buffer, str(day), ev_dir)
        tot["corrupt"] += n_corrupt
        tot["dups"] += n_dup
        tot["orders"] += st["purchases"]; tot["revenue"] += st["revenue"]
        tot["delayed_orders"] += st["delayed_orders"]
        for c, v in st["by_channel"].items():
            ch_acc[c][0] += v["count"]; ch_acc[c][1] += v["sum"]
        daily.append({"date": str(day), "sessions_human": st["sessions_human"],
                      "sessions_bot": st["sessions_bot"], "purchases": st["purchases"],
                      "revenue": st["revenue"]})
        if t % 10 == 0 or t == scale.n_days - 1:
            print(f"  day {t + 1:>3}/{scale.n_days} {day} | sessions={len(sess):>6,} | {time.time() - t0:5.1f}s")

    # 收尾: 迟到事件落在窗口后 1-2 天的 ingest 分区 / flush trailing late partitions
    for ing_date in sorted(buffer):
        tot["corrupt"] += _flush(np.random.default_rng([seed, 999]), buffer, ing_date, ev_dir)

    # -- 维表落盘(公开列) / write public dims
    users[["user_id", "signup_date", "acquisition_channel", "country"]].to_csv(dim_dir / "users.csv", index=False)
    products[["product_id", "category", "price"]].to_csv(dim_dir / "products.csv", index=False)

    # -- 真值卡 / the truth card
    truth = {
        "generated_at_scale": scale_name, "seed": seed,
        "window": {"start": str(config.START_DATE),
                   "end": str(config.START_DATE + timedelta(days=scale.n_days - 1))},
        "injected_constants": {
            "channel_checkout_mult": CH_M1, "channel_payment_mult": CH_M2,
            "funnel_base": {"product": P_PRODUCT, "cart": P_CART,
                            "checkout": P_CHECKOUT, "purchase": P_PURCHASE},
            "device_mults": {"m1": DEV_M1, "m2": DEV_M2},
            "weekend_lift": WEEKEND_LIFT,
            "flash": {"date": str(FLASH_DATE), "sessions": FLASH_SESS,
                      "funnel": FLASH_FUNNEL, "discount": FLASH_DISCOUNT},
            "dup_rate": DUP_RATE, "late_rate": LATE_RATE, "corrupt_rate": CORRUPT_RATE,
            "delivery_delay_rate": DELIVERY_DELAY_RATE,
            "delay_churn_mult": DELAY_CHURN_MULT, "delay_engage_mult": DELAY_ENGAGE_MULT,
            "base_daily_churn_hazard": BASE_HAZARD, "channel_churn_mult": CH_CHURN,
        },
        "realized": {
            "channel_cvr": {c: {"sessions": s, "purchases": p,
                                "cvr": round(p / s, 5) if s else None}
                            for c, (s, p) in ch_acc.items()},
            "totals": tot, "daily": daily,
        },
    }
    (truth_dir / "truth.json").write_text(json.dumps(truth, indent=2, ensure_ascii=False))
    # oracle 用户表: 流失日/延迟暴露日/λ, 供 notebook 对答案 / oracle table for notebooks
    oracle = users.rename(columns={"_lam": "lam", "_churn_day": "churn_day",
                                   "_delay_day": "delay_day", "_signup_off": "signup_off"})
    oracle.drop(columns=["_device_pref"]).to_parquet(truth_dir / "users_oracle.parquet", index=False)
    # 真值卡副本进 reports/(作品集证据) / a copy goes to committed reports/
    config.REPORTS_DIR.mkdir(exist_ok=True)
    (config.REPORTS_DIR / "truth_card.json").write_text(
        json.dumps({k: truth[k] for k in ("window", "injected_constants")}, indent=2))

    print(f"done in {time.time() - t0:.1f}s | human events={tot['events_human']:,} "
          f"bot={tot['events_bot']:,} dups={tot['dups']:,} late={tot['late']:,} "
          f"corrupt={tot['corrupt']:,} orders={tot['orders']:,}")
    return truth


def _flush(rng, buffer: dict, ing_date: str, ev_dir: Path) -> int:
    """把一个 ingest 分区写成 gzip JSONL(含损坏行) / write one partition as gz JSONL."""
    if ing_date not in buffer:
        return 0
    pdf = pd.concat(buffer.pop(ing_date), ignore_index=True)
    pdf = pdf.sample(frac=1, random_state=int(rng.integers(2**31))).reset_index(drop=True)  # 打乱, 模拟乱序到达
    lines = pdf.to_json(orient="records", lines=True).splitlines()         # C 级序列化, 每行一事件
    lines, n_bad = _corrupt_lines(rng, lines)
    part = ev_dir / f"ingest_date={ing_date}"
    part.mkdir(parents=True, exist_ok=True)
    with gzip.open(part / "part-0000.json.gz", "wt", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return n_bad


def main() -> None:
    ap = argparse.ArgumentParser(description="generate raw clickstream / 生成原始点击流")
    ap.add_argument("--scale", choices=list(config.SCALES), default="full")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    generate(args.scale, args.seed)


if __name__ == "__main__":
    main()
