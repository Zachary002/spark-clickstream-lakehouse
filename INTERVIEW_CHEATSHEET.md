# 🎯 Spark / 大数据面试速查表 · Interview Cheat Sheet

**中文**：每条都给"标准答案 + 本仓库里的实证位置"——面试时能指着自己的项目说"我测过"，比背书高一个段位。★ = 出现频率。
**English**: Every entry pairs the canonical answer with **where this repo proves it** — "I measured it in my project" beats recitation. ★ = frequency.

---

## A · 架构与执行模型 / Architecture & execution

**★★★ Spark 程序是怎么跑起来的？/ How does a Spark app execute?**
**中文**：Driver 解析代码生成逻辑计划 → Catalyst 优化 → 物理计划按 **shuffle 边界切成 stage** → 每个 stage 按分区数拆成 **task** 发给 executor。Action 触发执行，Transformation 全部惰性。
**English**: The driver builds the plan, Catalyst optimizes it, the physical plan splits into **stages at shuffle boundaries**, stages into per-partition **tasks** on executors. Actions trigger; transformations are lazy.
📍 notebook 03 §1：真实计划里的 `Scan → HashAggregate → Exchange → HashAggregate`。

**★★★ 宽依赖 vs 窄依赖？/ Wide vs narrow dependencies?**
**中文**：窄依赖（map/filter）父分区只喂一个子分区，流水线内完成；宽依赖（groupBy/join/distinct/repartition）需要跨分区重组 = shuffle = 网络+磁盘+序列化。
**English**: Narrow: each parent partition feeds one child — pipelined. Wide: data regroups across partitions = shuffle = network + disk + serde.

**★★ DataFrame/SQL vs RDD？**
**中文**：DataFrame 走 Catalyst + Tungsten（列存、全阶段代码生成、堆外内存），RDD 是黑盒闭包没法优化。今天写 RDD 的正当理由极少（自定义分区器、遗留代码）。
**English**: DataFrames get Catalyst + Tungsten (columnar, codegen, off-heap); RDD closures are opaque to the optimizer. Few valid RDD reasons remain.

---

## B · Shuffle 与调优 / Shuffle & tuning

**★★★ shuffle 分区数怎么定？/ How many shuffle partitions?**
**中文**：目标每分区 100-200MB。太多→任务调度开销与小文件；太少→并行不足与 spill。生产答案：开 AQE 让它按运行时字节数自动合并。
**English**: Target 100-200MB per partition. Too many → scheduling overhead & small files; too few → lost parallelism & spill. Production answer: AQE coalesces by observed bytes.
📍 notebook 03 §2/§8 实测：3M 行上 64 分区 1.0s、800 分区 11.7s；AQE 打开后 800 分区配置被救回 0.47s。

**★★★ broadcast join 何时用、何时炸？/ Broadcast joins: when, and when do they blow up?**
**中文**：小表 ⋈ 大表时广播小表，大表零 shuffle；默认阈值仅 10MB。炸点：广播表超内存 → driver/executor OOM 或超时；对 outer join 的方向有限制（不能广播保留全行的一侧）。
**English**: Broadcast the small side and the big table never shuffles; default threshold just 10MB. Failure modes: broadcasting something big → OOM/timeout; outer joins restrict which side may broadcast.
📍 notebook 03 §3 实测：3M ⋈ 1.2k，SMJ 1.29s vs broadcast 0.44s（×2.9），计划截图为证。

**★★★ 数据倾斜怎么治？/ How do you fix skew?**
**中文**：先诊断（Spark UI 里同 stage 内 task 时长/字节的 max≫median）。药方：① AQE skewJoin 自动拆大分区；② 聚合用两段式加盐（先 (key,salt) 部分聚合再合并）；③ 热 key 单独处理（剔除/单跑）。
**English**: Diagnose first (task max≫median within a stage). Cures: AQE skew-join splitting; two-phase salted aggregation; quarantine the hot keys.
📍 notebook 03 §6：爬虫账号造成头部/中位 ×231 的真实倾斜，加盐把分区不均从 ×N 拉平到 ≈×1。

**★★ cache/persist 的正确姿势？/ Caching, done right?**
**中文**：只缓存**被多次访问**的血缘节点；首次 action 付物化税，之后收利息；用完 `unpersist()`。内存紧张换 `MEMORY_AND_DISK_SER`。
**English**: Cache only lineage that's re-read; the first action pays materialization, later ones collect; `unpersist()` after. Under memory pressure, `MEMORY_AND_DISK_SER`.
📍 notebook 03 §5 的诚实数字：3 次访问尚未回本（物化 1.66s vs 每次省 ~0.3s）——**先数访问次数再缓存**。

**★★ 小文件问题 / The small-files problem**
**中文**：文件数=末段分区数。危害：NameNode/对象存储元数据压力、LIST 费用、读放大。治：写前 repartition、AQE 合并、Delta OPTIMIZE 压实。
**English**: File count = final-stage partitions. Harms metadata servers, LIST costs, read amplification. Fix: repartition before write, AQE coalescing, Delta OPTIMIZE.
📍 notebook 03 §7：同一张表 200 分区直写=53 个文件，coalesce(1)=1 个。

**★★ AQE 到底自动干了什么？/ What exactly does AQE do?**
**中文**：运行时用真实统计：① 合并过小 shuffle 分区；② 拆分倾斜分区；③ SMJ 动态降级为 broadcast。治不了烂 schema、烂布局、错误算法。
**English**: With runtime stats it coalesces small partitions, splits skewed ones, and demotes SMJ to broadcast. It cannot fix bad schemas, layouts, or algorithms.

---

## C · 存储与表格式 / Storage & table formats

**★★★ 为什么用 Parquet？/ Why Parquet?**
**中文**：列存三件套：只读所需列（列裁剪）、块级 min/max 统计（谓词下推跳块）、按列压缩编码。分析负载对行存是数量级优势。
**English**: Columnar trio: column pruning, block-level min/max stats for predicate pushdown, per-column compression. Order-of-magnitude wins for analytics.

**★★★ 分区(partitioning) vs 分桶(bucketing)？**
**中文**：分区=目录级裁剪，选**低基数、必被过滤**的列（本仓库 event_date）；分桶=文件内按 key 哈希预排布，服务重复 join/聚合免 shuffle。高基数列拿去分区=小文件灾难。
**English**: Partitioning prunes directories — pick low-cardinality, always-filtered columns (event_date here); bucketing pre-shuffles by key inside files to spare repeated joins. Partitioning on high-cardinality keys = small-file disaster.
📍 notebook 03 §4：分区裁剪实测 ×3.4，计划里的 `PartitionFilters` 为证。

**★★★ Delta Lake 解决了什么？/ What does Delta (lakehouse) add over bare Parquet?**
**中文**：事务日志带来：ACID 写入（并发安全）、MERGE upsert、时间旅行/版本回滚、schema 演进与约束、OPTIMIZE/Z-Order。裸 Parquet 目录没有"表"的概念，只有文件。
**English**: The transaction log brings ACID writes, MERGE upserts, time travel, schema evolution/constraints, OPTIMIZE/Z-Order. A bare Parquet directory is files, not a table.
📍 notebook 01 §8：MERGE 增量合并 + `DESCRIBE HISTORY` 的版本证据。

**★★ exactly-once 是怎么凑出来的？/ Where does exactly-once come from?**
**中文**：传输只承诺 at-least-once；exactly-once = 幂等写（确定性去重/MERGE by key）+ 原子提交（Delta 日志）。是**端到端性质**，不是某个组件的开关。
**English**: Transport gives at-least-once; exactly-once = idempotent writes (deterministic dedup / keyed MERGE) + atomic commits (the Delta log). An end-to-end property, not a toggle.
📍 silver.deduplicate + notebook 01 §3。

---

## D · 数据工程模式 / Data-engineering patterns

**★★★ Medallion 三层的意义 / Why medallion layers**
**中文**：bronze 忠实可重放（审计与事故回放的地面真相）；silver 集中全部清洗决策（一次实现处处复用）；gold 面向查询建模。依赖单向，任何层可从上游重建。
**English**: Bronze = faithful & replayable ground truth; silver = every cleaning decision in one place; gold = modeled for consumption. One-way dependencies; any layer rebuilds from upstream.

**★★★ 迟到数据 / Late-arriving data**
**中文**：批：全量重建（贵）或**受影响范围重述+MERGE**（本仓库：迟到事件会改会话边界，必须重算所属用户）。流：watermark 定义"等多久"，超时丢弃或旁路补账。
**English**: Batch: full rebuild, or affected-scope restatement + MERGE (late events move session boundaries → recompute those users). Streaming: watermarks bound the wait; beyond it, drop or side-channel.
📍 notebook 01 §8 演示 +114 条迟到事件被缝合回原会话。

**★★★ 数据质量怎么落地 / Operationalizing data quality**
**中文**：口诀：**行数守恒、键唯一、值域、跨表对账、及时性**；error 级失败非零退出挡住调度器。最有力的一条是行数守恒：每一行的消失必须有名有姓。
**English**: The set: row conservation, key uniqueness, value ranges, cross-table reconciliation, freshness — with error-severity failures exiting non-zero. Row conservation is the crown jewel: every vanished row needs a named cause.
📍 quality.py 的 9 项检查; `bronze 3,605,262 = silver 2,967,333 + dups 63,682 + bots 574,247`。

**★★ Spark 作业怎么测试 / How do you test Spark jobs?**
**中文**：变换写成纯函数（DataFrame→DataFrame），pytest 里 local session + 5 行手工小表钉死边界（30:00 整点算同会话吗？重复保留哪条？）；集成层用小规模合成数据端到端跑质量门。
**English**: Transforms as pure functions; pytest with a local session and 5-row hand-built tables pinning the edges (is exactly 30:00 the same session? which duplicate survives?); integration = small-scale synthetic end-to-end through the quality gate.
📍 tests/ 21 例，含 30 分钟边界、迟到重复、泄漏红线。

**★★ 幂等性为什么是第一美德 / Why idempotency first**
**中文**：调度器必然重试。overwrite 整分区/确定性 MERGE 让重跑无害；一切"append-only 无键"的写法都是运维债。
**English**: Schedulers retry — that's a law. Partition overwrites / deterministic MERGE make retries harmless; keyless appends are ops debt.

**★★ Spark 4 迁移暗雷 / Spark 4 migration landmine**
**中文**：ANSI 模式默认开启——烂 cast、除零、溢出从"静默 null"变"抛异常"。校验路径全面换 `try_cast/try_to_timestamp/try_divide`。
**English**: ANSI on by default — bad casts, divide-by-zero, overflow now throw instead of yielding null. Validation paths must adopt the `try_*` family.
📍 bronze.py 里被真实脏数据炸出来的一课。

---

## E · 流式与云 / Streaming & cloud

**★★ 批改流要动什么 / What changes going batch → streaming?**
**中文**：读端换 Structured Streaming（Kafka/cloudFiles），会话化改 `session_window` 或带状态的 flatMapGroupsWithState，迟到数据交给 watermark，写端 `foreachBatch` 里做同一个 MERGE——**silver 逻辑不变**。
**English**: Swap the source for Structured Streaming, sessionize via `session_window`/stateful ops, hand lateness to watermarks, and run the same MERGE in `foreachBatch` — **silver logic unchanged**.

**★★ EMR/Dataproc/Databricks 怎么选 / Choosing a platform**
**中文**：托管度递增、锁定度递增。定时批最省=Serverless（按 vCPU 秒）；重交互/协作=Databricks；已有深度云绑定跟云走。迁移成本被 `LAKEHOUSE_DATA_ROOT` 这类抽象压到最低。
**English**: Increasing managed-ness and lock-in. Scheduled batch → serverless per-second billing; heavy collaboration → Databricks; deep cloud ties → stay native. Abstractions like `LAKEHOUSE_DATA_ROOT` keep the switch cheap.
📍 docs/cloud_deployment.md 三平台命令级方案。

**★ executor 资源怎么配 / Sizing executors**
**中文**：经验起点：4-5 core/executor（HDFS/对象存储吞吐 sweet spot）、堆 4-8G+overhead 10%；shuffle 重的作业提高 `spark.sql.shuffle.partitions` 与磁盘。先量（UI 的 spill/GC 指标）再调。
**English**: Start at 4-5 cores per executor, 4-8G heap + ~10% overhead; shuffle-heavy jobs get more partitions and disk. Measure (spill/GC in the UI) before turning knobs.
