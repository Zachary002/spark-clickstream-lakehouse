# 云端部署 / Cloud Deployment

**中文**：整条流水线的 IO 都走 `LAKEHOUSE_DATA_ROOT` 一个环境变量——本地是 `./data`，云上指到对象存储即可整体迁移，代码零改动。本文给出 AWS / GCP / Databricks 三条落地路径与成本要点。
**English**: All pipeline IO flows through one env var, `LAKEHOUSE_DATA_ROOT` — `./data` locally, an object-store URI in the cloud, zero code change. This doc gives concrete paths for AWS, GCP and Databricks, plus cost notes.

```
本地 local                     AWS                          GCP
──────────────                ───────────────────────      ───────────────────────
./data                        s3://bucket/lake             gs://bucket/lake
local[*]                      EMR / EMR Serverless         Dataproc / Serverless
make pipeline                 aws emr-serverless …         gcloud dataproc jobs …
DuckDB/pandas 查询集市         Athena + Glue Catalog        BigQuery external tables
cron/make                     MWAA (Airflow)               Cloud Composer
```

---

## 1 · AWS：EMR Serverless + S3 + Glue/Athena

### 一次性准备 / One-time setup

```bash
aws s3 mb s3://my-lakehouse-demo
# 打包代码与依赖 / package code + deps
zip -r lakehouse.zip src/ -x "*__pycache__*"
aws s3 cp lakehouse.zip s3://my-lakehouse-demo/artifacts/
aws s3 sync data/raw s3://my-lakehouse-demo/lake/raw          # 原始数据上湖(或由 Kinesis Firehose 落)
aws emr-serverless create-application \
  --name lakehouse --type SPARK --release-label emr-7.5.0     # 自带 Spark 3.5/4.x + Delta
```

### 每次运行 / Each run

```bash
aws emr-serverless start-job-run \
  --application-id $APP_ID --execution-role-arn $ROLE \
  --job-driver '{
    "sparkSubmit": {
      "entryPoint": "s3://my-lakehouse-demo/artifacts/run_pipeline.py",
      "entryPointArguments": ["--stage", "all", "--scale", "full"],
      "sparkSubmitParameters": "--py-files s3://my-lakehouse-demo/artifacts/lakehouse.zip \
        --conf spark.executor.memory=8g --conf spark.executor.cores=4 \
        --conf spark.sql.shuffle.partitions=auto \
        --conf spark.emr-serverless.driver.disk=30g \
        --conf spark.jars.packages=io.delta:delta-spark_2.13:4.0.0"
    }}' \
  --configuration-overrides '{
    "applicationConfiguration": [{"classification": "spark-defaults", "properties": {
      "spark.executorEnv.LAKEHOUSE_DATA_ROOT": "s3a://my-lakehouse-demo/lake",
      "spark.emr.serverless.driverEnv.LAKEHOUSE_DATA_ROOT": "s3a://my-lakehouse-demo/lake"}}]}'
```

### 查询层 / Query layer

```sql
-- Glue Crawler 注册 gold 表后, Athena 直接查 / after a Glue crawl, query from Athena
SELECT event_date, gmv, cvr FROM gold_daily_kpis ORDER BY event_date;
```

**中文**：要点：EMR Serverless 免集群运维、按 vCPU-秒计费，适合定时批；常驻交互再上 EMR on EC2（spot 实例打 3-7 折）。S3 上必须用 `s3a://` + EMRFS/委托提交器，避免 rename 型提交的性能与一致性坑。
**English**: Notes: EMR Serverless is ops-free and billed per vCPU-second — right for scheduled batch; use EMR on EC2 (spot at 30-70% off) for long-lived interactive. On S3 always `s3a://` with the EMRFS/magic committer — rename-based commits are slow and unsafe on object stores.

---

## 2 · GCP：Dataproc Serverless + GCS + BigQuery

```bash
gcloud storage buckets create gs://my-lakehouse-demo --location=us-central1
gcloud storage rsync -r data/raw gs://my-lakehouse-demo/lake/raw

gcloud dataproc batches submit pyspark src/lakehouse/run_pipeline.py \
  --region=us-central1 --deps-bucket=gs://my-lakehouse-demo \
  --py-files=lakehouse.zip \
  --properties=spark.executor.memory=8g,spark.sql.shuffle.partitions=200,\
spark.dataproc.driverEnv.LAKEHOUSE_DATA_ROOT=gs://my-lakehouse-demo/lake,\
spark.executorEnv.LAKEHOUSE_DATA_ROOT=gs://my-lakehouse-demo/lake,\
spark.jars.packages=io.delta:delta-spark_2.13:4.0.0 \
  -- --stage all --scale full
```

```sql
-- BigQuery 外表直读 gold(BigLake/manifest) / external tables over gold
CREATE EXTERNAL TABLE mart.daily_kpis
OPTIONS (format='DELTA_LAKE', uris=['gs://my-lakehouse-demo/lake/gold/daily_kpis']);
```

**中文**：要点：Dataproc Serverless 与 EMR Serverless 定位相同；GCS 连接器内置无需装 jar。分析下游若在 BigQuery，可评估"gold 直接物化进 BigQuery"替代外表（查询更快，代价是双份存储）。
**English**: Notes: Dataproc Serverless mirrors EMR Serverless; the GCS connector is built in. If analytics lives in BigQuery, consider materializing gold into BigQuery native tables instead of externals (faster queries, duplicated storage).

---

## 3 · Databricks（最短路径 / the shortest path）

**中文**：Repos 挂载本仓库 → Workflows 建三个任务（`bronze+silver` → `gold+quality` → `ml`），集群选 Photon + autoscaling 2-8 节点；Delta/Unity Catalog 原生，`data/raw` 换成 Autoloader（`cloudFiles`）后天然增量摄取。
**English**: Mount this repo via Repos → a 3-task Workflow (`bronze+silver` → `gold+quality` → `ml`) on a Photon autoscaling cluster; Delta/Unity are native, and swapping the raw reader for Autoloader (`cloudFiles`) makes ingestion incremental out of the box.

```python
# Autoloader 替换 bronze.read_raw 的示意 / Autoloader sketch replacing bronze.read_raw
(spark.readStream.format("cloudFiles")
 .option("cloudFiles.format", "json")
 .schema(EVENT_SCHEMA)
 .load("s3://bucket/lake/raw/events")
 .writeStream.trigger(availableNow=True)                 # 微批语义, 精确一次
 .option("checkpointLocation", "s3://bucket/chk/bronze")
 .toTable("lakehouse.bronze_events"))
```

---

## 4 · 编排：Airflow DAG 映射 / Orchestration: the Airflow mapping

**中文**：`run_pipeline.py` 的顺序编排一比一翻译成 DAG；质量门的非零退出天然阻断下游。
**English**: `run_pipeline.py`'s ordering translates 1:1 into a DAG; the quality gate's non-zero exit blocks downstream for free.

```python
generate = BashOperator(task_id="ingest_upstream", ...)           # 生产上=Kafka/Firehose 落地
bronze   = EmrServerlessStartJobOperator(task_id="bronze", ...)   # --stage bronze
silver   = EmrServerlessStartJobOperator(task_id="silver", ...)
gold     = EmrServerlessStartJobOperator(task_id="gold", ...)
quality  = EmrServerlessStartJobOperator(task_id="quality", ...)  # 失败即断路
ml       = EmrServerlessStartJobOperator(task_id="ml_weekly", ...)
generate >> bronze >> silver >> gold >> quality >> ml
```

## 5 · 成本要点 / Cost notes

| 主题 | 做法 / practice |
|---|---|
| 计算 compute | Serverless 起步; 稳定负载迁 spot/preemptible 集群; 批作业错峰 |
| 存储 storage | gz JSONL 原始层 30 天后转 IA/Coldline; Delta `VACUUM` 控版本膨胀 |
| 查询 queries | gold 层小表化 + 分区键裁剪, Athena/BQ 按扫描量计费直接受益 |
| 小文件 small files | 定期 `OPTIMIZE`(Databricks)或 compaction 作业 — 对象存储 LIST 也是钱 |
| 可观测 observability | Spark UI 存 S3 (persistent app UI) + 行数守恒指标进 CloudWatch/BQ |

## 6 · CI / CD

```yaml
# .github/workflows/ci.yml 思路 / sketch
- run: pip install -r requirements.txt && pip install -e .
- run: python -m pytest            # 21 个变换测试, 4 分钟内
- run: python -m lakehouse.run_pipeline --stage all --scale small   # 端到端冒烟+质量门
```
