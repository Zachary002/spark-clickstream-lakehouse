"""全局配置：路径、时间窗口、规模档位。
Global config: paths, time window, scale presets.

云可移植性设计 / Cloud portability by design:
所有 Spark 读写路径都从 ``LAKEHOUSE_DATA_ROOT`` 派生（本地默认 ``./data``）。
在 EMR/Dataproc 上把它指到 ``s3a://bucket/lake`` 或 ``gs://bucket/lake``，
整条流水线代码零改动迁移（见 docs/cloud_deployment.md）。
Every Spark IO path derives from ``LAKEHOUSE_DATA_ROOT`` (default ``./data``).
Point it at ``s3a://...`` / ``gs://...`` on EMR/Dataproc and the whole
pipeline lifts to the cloud unchanged (see docs/cloud_deployment.md).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

# ---------------------------------------------------------------- 路径 / paths
# 项目根目录 = 本文件向上两级(src/lakehouse/config.py -> 项目根)
# project root = two levels above this file
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# 数据根：环境变量优先，便于切换到 s3a://、gs:// 等对象存储
# data root: env var wins, so it can point at object storage on the cloud
DATA_ROOT: str = os.environ.get("LAKEHOUSE_DATA_ROOT", str(PROJECT_ROOT / "data"))

# 各层路径（medallion 架构：bronze 原样落地 / silver 清洗建模 / gold 业务集市）
# layer paths (medallion: bronze=raw landing, silver=cleaned, gold=business marts)
RAW_EVENTS = f"{DATA_ROOT}/raw/events"          # 原始 JSONL.gz 日志 / raw gzipped JSONL logs
RAW_DIMS = f"{DATA_ROOT}/raw/dims"              # 维表 CSV / dimension CSVs
TRUTH_DIR = f"{DATA_ROOT}/raw/_truth"           # 生成器真值(仅 notebook 对答案用，流水线禁止读取)
                                                # generator ground truth (notebooks only; pipeline must NOT read)
BRONZE = f"{DATA_ROOT}/lake/bronze"
SILVER = f"{DATA_ROOT}/lake/silver"
GOLD = f"{DATA_ROOT}/lake/gold"
QUARANTINE = f"{DATA_ROOT}/lake/quarantine"     # 坏记录隔离区 / bad-record quarantine
MODELS_DIR = f"{DATA_ROOT}/models"

# 报告目录进 git（DQ 报告、真值卡、运行计时都是作品集证据）；
# 测试通过环境变量把它重定向到临时目录, 绝不污染正式报告。
# reports/ IS committed — DQ reports, truth card and timings are portfolio
# evidence; tests redirect it via env var so they never pollute the real ones.
REPORTS_DIR = Path(os.environ.get("LAKEHOUSE_REPORTS_DIR", PROJECT_ROOT / "reports"))

# ---------------------------------------------------------- 时间窗口 / window
START_DATE = date(2026, 5, 1)      # 事件窗口起点 / first event date
N_DAYS_FULL = 60                   # 完整档位天数 / days at full scale

# 流失模型的特征窗/标签窗切分（防泄漏：特征只能看切分日之前）
# churn feature/label split (leakage guard: features may only see before the cut)
CHURN_FEATURE_END = date(2026, 6, 14)   # 特征窗 5-01..6-14 (45 天 / 45d)
CHURN_LABEL_END = date(2026, 6, 29)     # 标签窗 6-15..6-29 (15 天 / 15d)

# ------------------------------------------------------------- 规模 / scales
@dataclass(frozen=True)
class Scale:
    """一档数据规模 / one data-scale preset."""

    name: str
    n_users: int        # 注册用户数 / registered users
    n_days: int         # 事件天数 / event days
    n_products: int     # SKU 数 / product count
    n_bots: int         # 爬虫账号数 / bot account count


# small: 秒级跑通，用于 pytest 与冒烟；full: 笔记本电脑上分钟级，≈450 万原始事件
# small: seconds, for pytest/smoke; full: minutes on a laptop, ≈4.5M raw events
# 爬虫账号数经校准: 会话占比 ≈2.5%, 事件占比 ≈12-15%(页面狂刷所致)
# bot count calibrated to ≈2.5% of sessions, ≈12-15% of events (page-spamming)
SCALES = {
    "small": Scale("small", n_users=6_000, n_days=14, n_products=300, n_bots=12),
    "full": Scale("full", n_users=160_000, n_days=N_DAYS_FULL, n_products=1_200, n_bots=260),
}
