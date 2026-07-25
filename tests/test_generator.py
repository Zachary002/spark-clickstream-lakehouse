"""生成器契约测试 / generator contract tests.

生成器是整个项目的"真值来源", 它自身必须先被钉死: 文件布局、行数守恒、
脏数据比例、渠道效应方向。 The generator is the project's source of truth,
so it gets pinned first: layout, row conservation, dirt rates, effect signs.
"""

import gzip
import json
from pathlib import Path

import pytest

from lakehouse import config
from lakehouse.generate_events import generate


@pytest.fixture(scope="module")
def truth(tmp_root):
    """跑一次 small 档生成, 全模块共享 / one small-scale run shared module-wide."""
    return generate("small", seed=42, data_root=f"{tmp_root}/data")


def _all_lines(tmp_root) -> list[str]:
    lines = []
    for f in sorted(Path(f"{tmp_root}/data/raw/events").glob("ingest_date=*/part-*.json.gz")):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            lines += [ln for ln in fh.read().splitlines() if ln]
    return lines


def test_partition_layout(truth, tmp_root):
    """每天一个 ingest 分区 + 窗口后 1-2 天的迟到尾巴 / one partition per day
    plus 1-2 trailing late-arrival partitions."""
    parts = sorted(Path(f"{tmp_root}/data/raw/events").glob("ingest_date=*"))
    n_days = config.SCALES["small"].n_days
    assert n_days <= len(parts) <= n_days + 2
    assert parts[0].name == f"ingest_date={config.START_DATE}"


def test_row_conservation(truth, tmp_root):
    """文件总行数 = 人类 + 爬虫 + 重复(损坏是替换不是增删)。
    total lines = human + bot + dups (corruption replaces, never adds/removes)."""
    t = truth["realized"]["totals"]
    assert len(_all_lines(tmp_root)) == t["events_human"] + t["events_bot"] + t["dups"]


def test_dirt_rates(truth):
    """脏数据比例落在注入率附近 / dirt rates land near their injected values."""
    t = truth["realized"]["totals"]
    total = t["events_human"] + t["events_bot"] + t["dups"]
    assert abs(t["dups"] / total - 0.018) < 0.006          # 重复率 ~1.8%
    assert abs(t["late"] / total - 0.04) < 0.015           # 迟到率 ~4%
    assert t["corrupt"] > 0                                 # 至少有损坏行


def test_corrupt_lines_are_really_corrupt(truth, tmp_root):
    """损坏行必须真的解析失败或时间戳非法 / corrupt lines must actually be bad."""
    n_bad = 0
    for ln in _all_lines(tmp_root):
        try:
            rec = json.loads(ln)
            if rec.get("event_ts") == "corrupted-clock":
                n_bad += 1
        except json.JSONDecodeError:
            n_bad += 1
    assert n_bad == truth["realized"]["totals"]["corrupt"]


def test_channel_effect_direction(truth):
    """注入的渠道效应方向可辨: email 转化 > display(乘数 1.3 vs 0.55)。
    the injected channel effect is recoverable: email CVR > display."""
    cvr = truth["realized"]["channel_cvr"]
    assert cvr["email"]["cvr"] > cvr["display"]["cvr"]


def test_dims_written(truth, tmp_root):
    users = Path(f"{tmp_root}/data/raw/dims/users.csv").read_text().splitlines()
    assert len(users) == config.SCALES["small"].n_users + 1               # +1 表头 / header
    oracle = Path(f"{tmp_root}/data/raw/_truth/users_oracle.parquet")
    assert oracle.exists()                                                 # 答案卡就位
