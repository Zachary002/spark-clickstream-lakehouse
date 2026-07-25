# 架构设计 / Architecture

## 总览 / Overview

**中文**：本项目实现一个批式 lakehouse：JSONL 原始日志经 medallion 三层（bronze/silver/gold）转化为业务集市与 ML 特征，全程 Delta Lake 表格式，数据质量层横切校验。
**English**: A batch lakehouse: raw JSONL logs flow through the three medallion layers (bronze/silver/gold) into business marts and ML features, on Delta Lake throughout, with a cross-cutting data-quality layer.

```
                        ┌───────────────────────────────────────────────┐
                        │              编排 orchestration                │
                        │        run_pipeline.py (生产上=Airflow)        │
                        └───────────────────────────────────────────────┘
 raw JSONL.gz            bronze                silver                 gold
┌─────────────┐   ┌────────────────┐   ┌─────────────────┐   ┌──────────────────┐
│ ingest_date │   │ 显式 schema     │   │ 去重(event_id)   │   │ daily_kpis       │
│ 分区日志     │──▶│ 坏行→隔离区     │──▶│ 爬虫过滤         │──▶│ funnel_*         │
│ 含脏数据     │   │ 忠实于到达状态  │   │ 30min 会话化     │   │ retention_cohorts│
└─────────────┘   │ 按到达日分区    │   │ 维表富化         │   │ rfm_segments     │
                  └───────┬────────┘   │ 按发生日分区     │   │ channel_daily    │
                          │            │ 增量: MERGE 重述 │   │ category_perf    │
                          ▼            └────────┬────────┘   └────────┬─────────┘
                  ┌────────────────┐            │                     │
                  │  quarantine    │            ▼                     ▼
                  │  (原文+原因)    │   ┌─────────────────┐   ┌──────────────────┐
                  └────────────────┘   │ quality.py 校验  │   │ churn_model.py   │
                                       │ 行数守恒/对账/…  │   │ LR + GBT (MLlib) │
                                       └─────────────────┘   └──────────────────┘
```

## 层契约 / Layer contracts

| 层 layer | 契约 contract | 分区 partitioning |
|---|---|---|
| bronze | 忠实于来源：不去重、不过滤，显式 schema，坏行隔离留证 / faithful: no dedup, no filtering, explicit schema, quarantine with evidence | `ingest_date`（到达日 / arrival day） |
| silver | 每行可信：exactly-once、无爬虫、已会话化、已富化 / trustworthy rows: exactly-once, bot-free, sessionized, enriched | `event_date`（发生日 / occurrence day） |
| gold | 每表回答一类业务问题，只依赖 silver / one question per table, reads silver only | 表粒度自身已小 / tables are small by grain |

**中文**：bronze 用**到达日**、silver 用**发生日**分区不是巧合：前者保证增量摄取的幂等边界，后者服务分析查询的裁剪。迟到数据在两者之间"搬家"，`is_late` 保留血缘。
**English**: Bronze partitions by **arrival day**, silver by **occurrence day** — deliberately: the former gives idempotent ingestion boundaries, the latter serves analytical pruning. Late data migrates between them; `is_late` keeps the lineage.

## 数据模型 / Data model

### silver.events（事件粒度 / event grain）
| 列 | 说明 |
|---|---|
| event_id | 全局唯一(去重键) / globally unique, the dedup key |
| event_ts / event_date | UTC 时间戳 / 发生日 |
| event_type / funnel_stage | page_view→…→purchase 与其序数 1-5 |
| user_id / session_id | 会话 id 由 30min 规则派生 / session id derived by the 30-min rule |
| device / channel / referrer / geo_country | 会话上下文 / session context |
| product_id / category / price | 商品上下文(view/cart 事件) |
| order_id / order_revenue / order_items / delivery_status | 订单字段(purchase 事件) |
| acquisition_channel / signup_date | 用户维富化 / user-dim enrichment |
| ingest_date / is_late / _source_file / _ingested_at | 血缘 / lineage |

### silver.sessions（会话粒度）· silver.orders（订单粒度）
**中文**：sessions 是分析主力事实表（漏斗、转化、跳出全在此粒度）；orders 服务 RFM 与履约分析。
**English**: `sessions` is the analytics workhorse (funnel/CVR/bounce live here); `orders` serves RFM and fulfillment analysis.

### gold 集市 / gold marts
`daily_kpis` · `funnel_daily` · `funnel_channel_daily` · `funnel_device_daily` · `channel_daily` · `retention_cohorts`(周 cohort × 周龄) · `rfm_segments`(五分位) · `category_performance` · `ml_churn_scores`

## 关键设计决策 / Key decisions

**中文**：**① 幂等重跑**。每层写入都是 `overwrite` 整表或确定性 MERGE——同一输入重跑一万次结果不变；调度器重试因此免费。
**English**: **① Idempotent reruns.** Every write is a full `overwrite` or a deterministic MERGE — identical inputs give identical outputs, so scheduler retries are free.

**中文**：**② 确定性去重**。`row_number() over (partition by event_id order by ingest_date, …) = 1`，而非 `dropDuplicates`（后者保留任意一条，跨运行不稳定）。
**English**: **② Deterministic dedup** via `row_number()` ordered by arrival, not `dropDuplicates` (which keeps an arbitrary copy and is unstable across runs).

**中文**：**③ 迟到数据 = 受影响范围重述**。增量单位不是"本批事件"而是"本批涉及用户的完整历史"：迟到事件可能改写会话边界，只有重算这些用户才正确（`silver.merge_incremental`）。
**English**: **③ Late data = affected-scope restatement.** The incremental unit is the full history of users the batch touches, because a late event can move session boundaries (`silver.merge_incremental`).

**中文**：**④ 质量门是硬闸**。`quality.py` 的 error 级失败让进程非零退出——CI/调度器直接挡住坏数据下行。核心是**行数守恒**：`raw = bronze + 隔离` 且 `bronze = silver + 重复 + 爬虫`，每一行的消失都有名有姓。
**English**: **④ Quality gates are hard gates.** Error-severity failures exit non-zero, so CI/schedulers block bad data. The centerpiece is **conservation of rows**: `raw = bronze + quarantine` and `bronze = silver + dups + bots` — every vanished row has a named cause.

**中文**：**⑤ 真值可对账**。生成器把注入的效应写进 `_truth/truth.json`；notebook 逐一核对（会话恢复 99.1%、渠道效应 r>0.99、隔离数 == 注入损坏数）。这是把"管道正确性"从主观声称变成客观测量。
**English**: **⑤ Truth-checkable.** The generator writes its injected effects to `_truth/truth.json`; notebooks reconcile each one (99.1% session recovery, channel effects at r>0.99, quarantine == injected corruption). Pipeline correctness becomes measurement, not assertion.

**中文**：**⑥ 变换即纯函数**。`deduplicate/sessionize/filter_bots/enrich` 都是 DataFrame→DataFrame 纯函数：全量与增量两条路径共用同一实现，pytest 用 5 行小表钉死边界（21 个测试）。
**English**: **⑥ Transforms are pure functions** (DataFrame→DataFrame): full and incremental paths share one implementation, and pytest pins the edges with 5-row tables (21 tests).

## 规模路径 / Scaling path

**中文**：本仓库在笔记本上处理 360 万行（3.5 分钟全流水线）。规模上移时**代码不变**，变的只有：
**English**: This repo does 3.6M rows in ~3.5 minutes on a laptop. Moving up the scale ladder, **the code stays put**; what changes:

| 规模 scale | 存储 storage | 计算 compute | 需要动的旋钮 knobs |
|---|---|---|---|
| ~10⁷ 行/天 | S3/GCS + Delta | 单集群按日批 | shuffle 分区≈数据量/128MB; executor 4-8G |
| ~10⁸ 行/天 | 同上, 分区+Z-Order | 增量 MERGE 替代全量重建 | AQE 全开; broadcast 阈值; 文件压实作业 |
| ~10⁹ 行/天 | 同上 + 分桶/liquid clustering | Structured Streaming + watermark | 状态存储; 每层 SLA 拆分独立作业 |
