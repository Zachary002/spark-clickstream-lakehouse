# 🏔️ Spark Clickstream Lakehouse — 端到端大数据湖仓项目 / An End-to-End Data Lakehouse on PySpark

> **中文**：一条工业形态的批式数据湖仓：**360 万行**带脏数据的电商点击流（重复投递、迟到 1-2 天、损坏行、爬虫流量）→ Medallion 三层（Bronze/Silver/Gold, Delta Lake）→ 9 项硬性数据质量门 → 经营分析集市 → MLlib 流失预警模型，外加一本**逐项实测**的 Spark 调优实验集。数据由真值注入的生成器产生——**每一步清洗、每一个分析结论、每一个模型系数都能对答案**。
> **English**: An industrial-shape batch lakehouse: **3.6M rows** of dirty e-commerce clickstream (duplicate delivery, 1-2-day late arrivals, corrupted lines, bot traffic) → medallion layers on Delta Lake → 9 hard data-quality gates → analytics marts → an MLlib churn model — plus a Spark tuning notebook where **every claim is measured**. The data comes from a truth-injected generator, so **every cleaning step, business finding and model coefficient is checkable against an answer key**.

**PySpark 4.1 · Delta Lake 4.3 · MLlib · pytest 21 ✓ · Python 3.10+ / Java 17-21 · 笔记本 3.5 分钟全流水线跑通 / full pipeline in ~3.5 min on a laptop**

---

## 为什么这个项目不一样 / Why this project is different

**中文**：绝大多数"大数据作品集"是把干净 CSV 读进 Spark 再 groupBy 一下。这个项目复刻的是**生产数据工程真正的难点**——而且每个难点都有可验证的解法：
**English**: Most "big data portfolios" read a clean CSV into Spark and groupBy it. This project reproduces what is actually hard about production data engineering — with a verifiable answer to each:

1. **脏数据是一等公民 / Dirt is a first-class citizen** — 生成器按真实采集链路注入 1.8% 重复（at-least-once）、4% 迟到 1-2 天、0.15% 损坏行、~16% 爬虫事件；流水线必须原样收下并逐类处置。/ The generator injects 1.8% duplicates, 4% late-by-1-2-days events, 0.15% corrupt lines and ~16% bot events, mirroring real collection paths; the pipeline must take them all and dispose of each by name.
2. **行数守恒记账 / Conservation-of-rows accounting** — `raw 3,610,647 = bronze 3,605,262 + 隔离 5,385`（隔离数与注入损坏数**分毫不差**）；`bronze = silver 2,967,333 + 重复 63,682 + 爬虫 574,247`。任何一行消失都有名有姓。/ Quarantine equals injected corruption **to the row**; every removed row has a named cause.
3. **每个结论都对答案 / Every finding reconciles against truth** — 30 分钟会话化恢复率 99.1%；周末效应实测 ×1.165 vs 注入 ×1.18；移动端结账摩擦实测 14.9% vs 注入 15%；五渠道转化效应 r>0.99；流失模型把注入的"履约延迟 ×2.3 风险"从系数里挖了回来。/ Session recovery 99.1%; weekend lift ×1.165 vs ×1.18 injected; mobile checkout gap 14.9% vs 15%; channel effects at r>0.99; the churn model rediscovers the injected delivery-delay hazard.
4. **调优靠测量不靠背诵 / Tuning by stopwatch, not folklore** — 同一聚合在 8/64/200/800 shuffle 分区下 2.2/1.0/6.0/11.7 秒；broadcast 比 sort-merge 快 ×2.9；分区裁剪 ×3.4；AQE 把配错的 800 分区从 11.7s 救回 0.47s；小文件 53→1。/ All measured on the real 3M-row table, with query-plan evidence.
5. **变换皆可测试 / Transforms are testable** — 去重/会话化/爬虫过滤/泄漏边界都是纯函数，21 个 pytest 用 5 行小表钉死边界（恰好 30:00 算同会话吗？重复保留哪条？）。/ 21 tests pin the edges with 5-row tables.

## 架构 / Architecture

```
 raw JSONL.gz            BRONZE                 SILVER                  GOLD
┌──────────────┐   ┌─────────────────┐   ┌──────────────────┐   ┌───────────────────┐
│ ingest_date= │   │ 显式 schema      │   │ event_id 确定性去重│   │ daily_kpis        │
│ 分区·含脏数据 │──▶│ 坏行→隔离区留证  │──▶│ UA+速率双重除爬虫  │──▶│ funnel_(渠道/设备) │
│ 61 个到达分区 │   │ 按「到达日」分区 │   │ 30min 窗口会话化   │   │ retention_cohorts │
└──────────────┘   └────────┬────────┘   │ broadcast 维表富化 │   │ rfm_segments      │
                            ▼            │ 按「发生日」分区    │   │ channel_daily     │
                   ┌─────────────────┐   │ 迟到→MERGE 重述    │   │ ml_churn_scores   │
                   │ QUARANTINE      │   └────────┬─────────┘   └─────────┬─────────┘
                   │ (原文+拒收原因)  │            ▼                       ▼
                   └─────────────────┘   ┌──────────────────┐   ┌───────────────────┐
                                         │ quality.py 质量门 │   │ churn_model.py    │
                                         │ 9 检查·失败即熔断 │   │ LR(CV调参) + GBT  │
                                         └──────────────────┘   └───────────────────┘
```

## 项目地图 / Project map

```
spark-clickstream-lakehouse/
├── src/lakehouse/
│   ├── generate_events.py   # 真值注入生成器: 16万用户×60天, 全部效应写入答案卡
│   ├── bronze.py            # 显式 schema · PERMISSIVE 解析 · try_to_timestamp 校验 · 隔离区
│   ├── silver.py            # 纯函数变换: 去重/爬虫/会话化/富化 + Delta MERGE 增量重述
│   ├── gold.py              # 9 张业务集市(日KPI/漏斗/留存/RFM/品类)
│   ├── quality.py           # 9 项校验: 行数守恒·键唯一·会话规则·GMV对账·漏斗单调…
│   ├── churn_model.py       # MLlib Pipeline: 特征工程(防泄漏)·CV·双模型·十分位提升
│   ├── run_pipeline.py      # 编排器: 一条命令跑全湖仓, 计时+指标落盘
│   ├── session.py           # SparkSession 工厂(UTC·AQE·Delta·JDK 自动探测)
│   └── nbstyle.py           # 图表样式(CVD 校验过的调色板)
├── notebooks/               # 4 本已执行的双语 notebook(见下表)
├── tests/                   # 21 个变换级测试(pytest + 本地 SparkSession)
├── docs/
│   ├── architecture.md      # 层契约·数据模型·设计决策·规模路径
│   └── cloud_deployment.md  # AWS EMR / GCP Dataproc / Databricks 命令级方案
├── reports/                 # 质量报告·真值卡·流水线计时·模型指标(每次运行落盘)
├── assets/                  # notebook 导出的关键图
└── INTERVIEW_CHEATSHEET.md  # Spark 面试速查: 每条答案都指向仓库里的实证
```

## 四本 notebook / The four notebooks

| # | 主题 / Topic | 关键产出 / Key deliverables |
|---|---|---|
| [01](notebooks/01_lakehouse_walkthrough.ipynb) | 湖仓漫游 / the data's journey | 脏数据现场 · 隔离对账(**与注入分毫不差**) · 去重取证 · 会话恢复 99.1% · 行数守恒瀑布 · **Delta MERGE 迟到重述实演**(+114 行归位) · 时间旅行 |
| [02](notebooks/02_business_analytics.ipynb) | 经营分析 / business analytics | GMV 三因子分解(闪购 ×2.8 = 流量×1.9·转化×1.6·折扣×0.88) · 漏斗与渠道(注入 vs 实测 r>0.99) · 移动端结账摩擦 · cohort 留存热图 · RFM · 给业务的五条备忘录 |
| [03](notebooks/03_performance_tuning.ipynb) | 性能调优实验 / measured tuning | shuffle 分区 8/64/200/800 实测 · broadcast ×2.9 · 分区裁剪 ×3.4 · 缓存回本点分析 · 倾斜 ×231 与加盐 · 小文件 53→1 · **AQE 把错配从 11.7s 救回 0.47s** |
| [04](notebooks/04_churn_model.ipynb) | 流失预警 / churn ML | 时间外推切分+防泄漏三道防线 · GBT AUC 0.759 / 前十分位提升 ×1.97 · 校准曲线 · **对答案: 注入的履约延迟/渠道风险被系数还原** · oracle 拆解"真流失 vs 休眠" · ROI 测算 |

## 一图流亮点 / Highlights in figures

| | |
|---|---|
| ![行数守恒](assets/row_accounting_waterfall.png) | ![渠道真值](assets/channel_cvr_truthcheck.png) |
| 每一行的去向都有名有姓 / every row's fate, named | 五渠道效应注入 vs 实测贴着 y=x / injected vs realized |
| ![AQE](assets/tuning_shuffle_partitions.png) | ![留存](assets/retention_heatmap.png) |
| 同一聚合, 分区数 8→800 的实测代价 / measured, not recited | 周 cohort 留存结构稳定 / weekly cohorts |
| ![闪购](assets/flash_decomposition.png) | ![流失](assets/churn_decile_lift.png) |
| 闪购 GMV=流量×转化×折扣, 与注入吻合 / flash decomposed | 前 10% 名单流失率 ×1.97 于基准 / decile lift |

## 快速开始 / Quickstart

```bash
# 前置: Python 3.10+ 与 Java 17/21 (macOS: brew install openjdk@21; session.py 会自动探测)
# prereqs: Python 3.10+ and Java 17/21 (auto-detected by session.py)
make setup          # venv + 依赖 + editable 安装
make pipeline       # 生成 4.5M 事件 → bronze → silver → gold → 质量门 → 流失模型 (~4 min)
make test           # 21 个变换测试
make notebooks      # 顺序重执行 4 本 notebook
```

**中文**：单独跑某一层：`python -m lakehouse.run_pipeline --stage silver`；小规模冒烟：`--scale small`（14 天/4 万行，秒级）。
**English**: One layer at a time via `--stage`; `--scale small` gives a seconds-long smoke run.

## 上云 / To the cloud

**中文**：所有 IO 走 `LAKEHOUSE_DATA_ROOT` 环境变量——指到 `s3a://` / `gs://` 即整体迁移，代码零改动。[docs/cloud_deployment.md](docs/cloud_deployment.md) 给出 **EMR Serverless、Dataproc Serverless、Databricks** 三条命令级路径 + Airflow 编排映射 + 成本要点（spot、存储分层、小文件与 LIST 费用、`VACUUM`）。
**English**: All IO flows through `LAKEHOUSE_DATA_ROOT` — point it at `s3a://`/`gs://` and the pipeline lifts unchanged. The deployment doc gives command-level paths for **EMR Serverless, Dataproc Serverless and Databricks**, the Airflow mapping, and cost practices.

## 质量与可信度 / Quality & trust

```
✅ row_accounting    bronze=3,605,262 vs silver+dups+bots=3,605,262   (exact)
✅ event_id_unique   rows=2,967,333 distinct=2,967,333
✅ session_gap_rule  30min 规则双向零违例 / zero violations both directions
✅ gmv_reconciles    orders=$4,328,210.74 == kpis=$4,328,210.74
✅ funnel_monotonic · no_null_keys · ts_in_window · product_fk · cvr_band
```

**中文**：以上是 `reports/dq_report.md` 的真实运行输出；error 级失败会让流水线非零退出——质量门就是发布闸门。
**English**: That block is the real `reports/dq_report.md` output; error-severity failures exit non-zero — the quality gate is the release gate.

## 这个项目展示的能力 / Skills on display

**中文**：PySpark DataFrame/窗口函数/Join 策略 · Delta Lake(ACID/MERGE/时间旅行) · Medallion 建模与迟到数据重述 · 数据质量工程(守恒记账/对账/熔断) · Spark 调优(以测代背) · MLlib Pipeline 与防泄漏纪律 · 变换级测试 · 云迁移设计(EMR/Dataproc/Databricks) · 双语技术写作。
**English**: PySpark & window functions & join strategies · Delta Lake (ACID/MERGE/time travel) · medallion modeling with late-data restatement · data-quality engineering (conservation accounting, reconciliation, circuit breaking) · measured Spark tuning · MLlib pipelines with leakage discipline · transform-level testing · cloud portability (EMR/Dataproc/Databricks) · bilingual technical writing.

---

**中文**：数据为合成数据（真值注入正是本项目的方法论核心）；生成器、注入常数与实现值全部公开在 `reports/truth_card.json`。
**English**: The data is synthetic by design — truth injection *is* the methodology; the generator, injected constants and realized values are all public in `reports/truth_card.json`.
