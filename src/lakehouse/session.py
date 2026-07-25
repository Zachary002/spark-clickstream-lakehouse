"""SparkSession 工厂：本地/云统一入口。
SparkSession factory: one entry point for local and cloud runs.
"""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

# Spark 4.x 官方支持 Java 17/21。Java 25 会在 spark-submit 解析依赖时触发
# Hadoop 的 Subject.getSubject 崩溃(JEP 486 移除 SecurityManager 所致)。
# Spark 4.x supports Java 17/21. Java 25 crashes Hadoop's Subject.getSubject
# during spark-submit dependency resolution (SecurityManager removed, JEP 486).
_JDK_CANDIDATES = [
    "/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home",
    "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
    "/usr/local/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home",
    "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
    "/usr/lib/jvm/java-21-openjdk-amd64",  # Debian/Ubuntu (CI、云虚机常见)
    "/usr/lib/jvm/java-17-openjdk-amd64",
]


def _pin_java_home() -> None:
    """把 JAVA_HOME 固定到受支持的 JDK / pin JAVA_HOME to a supported JDK.

    优先级: 显式 LAKEHOUSE_JAVA_HOME > 已知安装位置 > 系统现状(听天由命)。
    Priority: explicit LAKEHOUSE_JAVA_HOME > known install paths > whatever
    the system has (fingers crossed).
    """
    explicit = os.environ.get("LAKEHOUSE_JAVA_HOME")
    if explicit:
        os.environ["JAVA_HOME"] = explicit
        return
    for cand in _JDK_CANDIDATES:
        if Path(cand, "bin/java").exists():
            os.environ["JAVA_HOME"] = cand                                 # pyspark 启动器读这个环境变量
            return


def get_spark(
    app_name: str = "lakehouse",
    *,
    shuffle_partitions: int = 64,
    use_delta: bool = True,
    driver_memory: str = "4g",
    extra_conf: dict | None = None,
) -> SparkSession:
    """构建 SparkSession / build a SparkSession.

    - 本地默认 ``local[*]``；设 ``SPARK_MASTER`` 环境变量可指向集群(YARN/K8s)。
      Defaults to ``local[*]``; set env ``SPARK_MASTER`` to target a cluster.
    - 时区统一 UTC：事件时间戳解析、窗口聚合都不受本机时区污染（生产事故高发点）。
      Session timezone pinned to UTC so timestamp parsing/windowing never
      depends on the host timezone (a classic production footgun).
    - shuffle 分区默认 64：本地数据量下 200(默认值)会产生大量空任务。
      64 shuffle partitions locally — the 200 default just spawns empty tasks
      at this data size (tuned & benchmarked in notebook 03).
    """
    _pin_java_home()                                                       # 必须在 JVM 启动前设置
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # AQE：运行时自适应合并小分区、处理倾斜 join / adaptive query execution
        .config("spark.sql.adaptive.enabled", "true")
        # 本地跑关掉 UI，省端口与内存 / no web UI needed for local batch runs
        .config("spark.ui.enabled", os.environ.get("SPARK_UI", "false"))
        # 控制台进度条会污染 notebook 输出 / progress bars litter notebook outputs
        .config("spark.ui.showConsoleProgress", "false")
    )

    if use_delta:
        # Delta Lake 需要注册 SQL 扩展与 catalog 实现（ACID、MERGE、时间旅行的来源）
        # Delta needs its SQL extension + catalog registered (ACID/MERGE/time-travel)
        from delta import configure_spark_with_delta_pip

        builder = (
            builder.config(
                "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
            ).config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        # configure_spark_with_delta_pip 负责把与 pyspark 版本匹配的 delta jar 挂到 classpath
        # attaches the delta jars matching the installed pyspark version
        builder = configure_spark_with_delta_pip(builder)

    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)

    return builder.getOrCreate()
