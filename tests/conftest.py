"""pytest 共享夹具 / shared pytest fixtures.

隔离原则 / Isolation principles:
    - 数据根与报告目录都强制指到临时目录 — 测试绝不碰真实数据湖。
      data root & reports dir are FORCED to temp dirs — tests never touch the lake.
    - 表格式切到 parquet — 免去 Delta jar 解析, 测试会话秒级启动。
      format flipped to parquet — no Delta jar resolution, session starts fast.
    - SparkSession 会话级复用 — JVM 启动 ~8s, 每个测试各起一个不可接受。
      one SparkSession per pytest session — an 8s JVM per test is unacceptable.
"""

import os
import tempfile

# 必须在任何 lakehouse 模块导入之前设置(config 在导入时读取环境变量)
# MUST happen before any lakehouse import — config reads env at import time
_TMP = tempfile.mkdtemp(prefix="lakehouse-test-")
os.environ["LAKEHOUSE_DATA_ROOT"] = f"{_TMP}/data"
os.environ["LAKEHOUSE_REPORTS_DIR"] = f"{_TMP}/reports"
os.environ["LAKEHOUSE_FORMAT"] = "parquet"

import pytest  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    from lakehouse.session import get_spark

    s = get_spark("tests", shuffle_partitions=4, use_delta=False, driver_memory="2g")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def tmp_root():
    return _TMP
