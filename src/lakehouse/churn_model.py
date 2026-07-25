"""流失预警模型（Spark MLlib）。
Churn early-warning model on Spark MLlib.

任务定义 / Task definition:
    时间外推切分——特征窗 = 数据最后 15 天之前的全部历史, 标签窗 = 最后 15 天。
    标签: 特征窗内活跃、标签窗内零会话 ⇒ churned=1。
    Out-of-time split: features from everything before the last 15 days,
    label = zero sessions in those last 15 days (given prior activity).

防泄漏纪律(面试必考) / Leakage discipline (interview staple):
    - 每个特征只用 ≤ feature_end 的数据 — SQL 里显式 filter, 不靠自觉。
      every feature filters to ≤ feature_end explicitly in the SQL.
    - 训练/测试按 user_id 哈希切分, 同一用户绝不横跨两侧。
      train/test split by hashing user_id — a user never straddles the split.
    - 标准化/编码器只在训练集上 fit(Pipeline 保证)。
      scalers/encoders fit on train only (the Pipeline guarantees it).

真值可对账 / Truth-checkable:
    生成器注入: 履约延迟 → 流失风险 ×2.3、display 渠道 ×1.6、低活跃 ×1.45。
    模型的系数/重要性必须把这些因子找回来(notebook 04 对答案)。
    The generator injected delayed-delivery ×2.3, display channel ×1.6 and
    low-engagement ×1.45 hazards; the model must rediscover them (notebook 04).
"""

from __future__ import annotations

import json
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (OneHotEncoder, StandardScaler, StringIndexer,
                                VectorAssembler)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import config, io_utils

LABEL_WINDOW_DAYS = 15      # 标签观察窗 / label observation window
NUMERIC_FEATURES = [
    "recency_days", "frequency", "active_days", "total_events",
    "avg_session_min", "mobile_share", "n_orders", "monetary",
    "cart_abandon_rate", "recent_share", "delivery_delayed", "signup_age_days",
]


# ══════════════════════════════════════════ 特征工程 / feature engineering
def build_features(spark: SparkSession) -> tuple[DataFrame, str]:
    """会话/订单表 → 用户级特征+标签 / session & order tables → user features+label."""
    from datetime import timedelta

    sess = io_utils.read_table(spark, f"{config.SILVER}/sessions")
    orders = io_utils.read_table(spark, f"{config.SILVER}/orders")

    # 切分日从数据推导: 标签窗 = 数据尾部 15 天(数据不足 45 天时按跨度 1/3 缩放,
    # 保证小规模测试也有非空的特征窗) / label window = trailing 15 days, scaled
    # down to span/3 on short datasets so tests keep a non-empty feature window
    lo, max_date = sess.agg(F.min("event_date"), F.max("event_date")).collect()[0]
    span = (max_date - lo).days + 1
    label_days = min(LABEL_WINDOW_DAYS, max(3, span // 3))
    feature_end = str(max_date - timedelta(days=label_days))

    hist = sess.filter(F.col("event_date") <= feature_end)                 # 特征窗会话
    fut = sess.filter(F.col("event_date") > feature_end)                   # 标签窗会话

    # 特征窗最后 14 天的活跃占比 — 下降趋势是流失前兆 / share of activity in the
    # last 14 feature-window days — a fading trend foreshadows churn
    recent_cut = str(max_date - timedelta(days=label_days + 14))

    feats = hist.groupBy("user_id").agg(
        F.datediff(F.lit(feature_end), F.max("event_date")).alias("recency_days"),
        F.count("*").alias("frequency"),
        F.countDistinct("event_date").alias("active_days"),
        F.sum("n_events").alias("total_events"),
        (F.avg("duration_s") / 60).alias("avg_session_min"),
        F.avg((F.col("device") == "mobile").cast("int")).alias("mobile_share"),
        F.sum("converted").alias("n_orders"),
        F.coalesce(F.sum("revenue"), F.lit(0.0)).alias("monetary"),
        # 加购未买占加购比 / carted-but-not-bought over carted
        (F.sum(((F.col("max_stage") >= 3) & (F.col("converted") == 0)).cast("int"))
         / F.greatest(F.sum((F.col("max_stage") >= 3).cast("int")), F.lit(1))
         ).alias("cart_abandon_rate"),
        F.avg((F.col("event_date") > recent_cut).cast("int")).alias("recent_share"),
        F.max("acquisition_channel").alias("acquisition_channel"),
        F.datediff(F.lit(feature_end), F.min(F.col("signup_date").cast("date"))).alias("signup_age_days"),
    )
    # 履约延迟经历(因果注入的流失驱动) / delayed-delivery exposure (injected driver)
    delayed = (orders.filter(F.col("event_date") <= feature_end)
               .groupBy("user_id")
               .agg(F.max((F.col("delivery_status") == "delayed").cast("int"))
                    .alias("delivery_delayed")))
    feats = feats.join(delayed, "user_id", "left").fillna({"delivery_delayed": 0})

    # 标签: 标签窗内零会话 / label: zero sessions in the label window
    active_future = fut.select("user_id").distinct().withColumn("_active", F.lit(1))
    feats = (feats.join(active_future, "user_id", "left")
             .withColumn("churned", F.when(F.col("_active").isNull(), 1).otherwise(0))
             .drop("_active"))
    return feats, feature_end


# ══════════════════════════════════════════════ 训练与评估 / train & eval
def train(spark: SparkSession) -> dict:
    t0 = time.time()
    feats, feature_end = build_features(spark)

    # 哈希切分: 稳定可复现, 且天然按用户隔离 / hash split: stable & user-disjoint
    feats = feats.withColumn("_bucket", F.pmod(F.xxhash64("user_id"), F.lit(100)))
    train_df = feats.filter(F.col("_bucket") < 80).cache()
    test_df = feats.filter(F.col("_bucket") >= 80).cache()

    # ---- 共享特征阶段 / shared feature stages
    idx = StringIndexer(inputCol="acquisition_channel", outputCol="ch_idx",
                        handleInvalid="keep")
    ohe = OneHotEncoder(inputCols=["ch_idx"], outputCols=["ch_ohe"])
    asm = VectorAssembler(inputCols=NUMERIC_FEATURES + ["ch_ohe"],
                          outputCol="features_raw", handleInvalid="keep")

    # ---- 逻辑回归: 要标准化(L1/L2 惩罚对尺度敏感), 系数可解释
    # ---- LR: needs scaling (penalties are scale-sensitive); coefficients tell the story
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=True, withStd=True)
    lr = LogisticRegression(featuresCol="features", labelCol="churned")
    lr_pipe = Pipeline(stages=[idx, ohe, asm, scaler, lr])
    grid = (ParamGridBuilder()
            .addGrid(lr.regParam, [0.001, 0.01, 0.1])
            .addGrid(lr.elasticNetParam, [0.0, 0.5])
            .build())
    evaluator = BinaryClassificationEvaluator(labelCol="churned",
                                              metricName="areaUnderROC")
    cv = CrossValidator(estimator=lr_pipe, estimatorParamMaps=grid,
                        evaluator=evaluator, numFolds=3, parallelism=4, seed=7)
    lr_model = cv.fit(train_df)

    # ---- GBT: 树模型不需要标准化(分裂点对单调变换不变) — 刻意不加 scaler
    # ---- GBT: trees are invariant to monotone rescaling — scaler deliberately absent
    gbt = GBTClassifier(featuresCol="features_raw", labelCol="churned",
                        maxDepth=5, maxIter=60, stepSize=0.1,
                        subsamplingRate=0.8, seed=7)
    gbt_model = Pipeline(stages=[idx, ohe, asm, gbt]).fit(train_df)

    # ---- 测试集评估 / test-set evaluation
    out = {}
    scored = {}
    for name, model in [("lr", lr_model.bestModel), ("gbt", gbt_model)]:
        pred = model.transform(test_df).withColumn(
            "churn_prob", vector_to_array("probability")[1])               # 取正类概率
        auc = evaluator.evaluate(pred)
        pr = BinaryClassificationEvaluator(labelCol="churned",
                                           metricName="areaUnderPR").evaluate(pred)
        out[name] = {"auc_roc": round(auc, 4), "auc_pr": round(pr, 4)}
        scored[name] = pred

    # ---- 特征名对齐(OHE 展开后) / feature names after OHE expansion
    labels = lr_model.bestModel.stages[0].labelsArray[0]                   # StringIndexer 类别顺序
    feat_names = NUMERIC_FEATURES + [f"channel_{c}" for c in labels[:-1]]  # dropLast=true 少一列
    lr_best = lr_model.bestModel.stages[-1]
    out["lr"]["best_params"] = {"regParam": lr_best.getRegParam(),
                                "elasticNetParam": lr_best.getElasticNetParam()}
    out["lr"]["coefficients"] = dict(zip(feat_names,
                                         [round(float(c), 4) for c in lr_best.coefficients]))
    gbt_last = gbt_model.stages[-1]
    out["gbt"]["importances"] = dict(zip(feat_names,
                                         [round(float(v), 4) for v in gbt_last.featureImportances]))

    # ---- 双模型打分合表(notebook 画 ROC/校准对比用) / both models' scores, one table
    pred = (scored["gbt"].select("user_id", "churned",
                                 F.col("churn_prob").alias("prob_gbt"))
            .join(scored["lr"].select("user_id", F.col("churn_prob").alias("prob_lr")),
                  "user_id"))
    # ---- 十分位提升表(运营视角: 前 10% 名单抓住多少流失) / decile lift table
    from pyspark.sql.window import Window
    pred = pred.withColumn("decile", F.ntile(10).over(Window.orderBy(F.desc("prob_gbt"))))
    lift = (pred.groupBy("decile")
            .agg(F.count("*").alias("users"), F.avg("churned").alias("churn_rate"),
                 F.sum("churned").alias("churners"))
            .orderBy("decile"))                                            # decile 1 = 最高风险 10%
    base_rate = pred.agg(F.avg("churned")).collect()[0][0]
    lift_rows = [r.asDict() for r in lift.collect()]
    for r in lift_rows:
        r["lift"] = round(r["churn_rate"] / base_rate, 3)                  # 相对基准的富集倍数

    out["base_churn_rate"] = round(base_rate, 4)
    out["feature_end"] = feature_end
    out["n_train"], out["n_test"] = train_df.count(), test_df.count()
    out["lift_by_decile"] = lift_rows
    out["seconds"] = round(time.time() - t0, 1)

    # ---- 落盘: 模型、指标、打分表(notebook 04 画图用) / persist artifacts
    gbt_model.write().overwrite().save(f"{config.MODELS_DIR}/churn_gbt")
    io_utils.write_table(pred, f"{config.GOLD}/ml_churn_scores")
    config.REPORTS_DIR.mkdir(exist_ok=True)
    (config.REPORTS_DIR / "churn_metrics.json").write_text(json.dumps(out, indent=2))
    io_utils.record_metrics("ml_churn", {"auc_gbt": out["gbt"]["auc_roc"],
                                         "auc_lr": out["lr"]["auc_roc"],
                                         "seconds": out["seconds"]})
    train_df.unpersist(); test_df.unpersist()
    return out
