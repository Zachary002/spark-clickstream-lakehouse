"""流水线编排器：一条命令跑通全湖仓。
Pipeline orchestrator: the whole lakehouse in one command.

    python -m lakehouse.run_pipeline --stage all --scale full
    python -m lakehouse.run_pipeline --stage silver          # 单跑一层 / one layer

生产对应物 / Production counterpart:
    这里的顺序编排在生产上会交给 Airflow/Dagster——每个 build_* 函数即一个
    task, 依赖边 bronze→silver→gold→quality→ml 不变(见 docs/cloud_deployment.md)。
    In production this ordering belongs to Airflow/Dagster — each build_* is
    one task; the dependency edges stay identical.
"""

from __future__ import annotations

import argparse
import json
import time

from lakehouse import bronze, churn_model, config, gold, io_utils, quality, silver
from lakehouse.generate_events import generate
from lakehouse.session import get_spark

STAGES = ["generate", "bronze", "silver", "gold", "quality", "ml"]


def main() -> None:
    ap = argparse.ArgumentParser(description="run the lakehouse pipeline / 运行湖仓流水线")
    ap.add_argument("--stage", choices=STAGES + ["all"], default="all")
    ap.add_argument("--scale", choices=list(config.SCALES), default="full")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    todo = STAGES if args.stage == "all" else [args.stage]

    if args.stage == "all" and io_utils.METRICS_PATH.exists():
        io_utils.METRICS_PATH.unlink()                                     # 全量运行从干净指标开始

    timings: dict[str, float] = {}
    spark = None
    if set(todo) - {"generate"}:
        spark = get_spark("lakehouse-pipeline")
        spark.sparkContext.setLogLevel("WARN")                             # 静音 INFO 噪声

    for stage in todo:
        t0 = time.time()
        print(f"\n━━ stage: {stage} " + "━" * 40)
        if stage == "generate":
            generate(args.scale, args.seed)
        elif stage == "bronze":
            print(" ", bronze.build_bronze(spark))
        elif stage == "silver":
            print(" ", silver.build_silver_events(spark))
            print(" ", silver.build_silver_sessions(spark))
            print(" ", silver.build_silver_orders(spark))
        elif stage == "gold":
            print(" ", gold.build_all(spark))
        elif stage == "quality":
            quality.run_quality(spark)
        elif stage == "ml":
            m = churn_model.train(spark)
            print(f"  GBT AUC={m['gbt']['auc_roc']} LR AUC={m['lr']['auc_roc']} "
                  f"top-decile lift={m['lift_by_decile'][0]['lift']}×")
        timings[stage] = round(time.time() - t0, 1)

    if spark:
        spark.stop()
    config.REPORTS_DIR.mkdir(exist_ok=True)
    (config.REPORTS_DIR / "pipeline_run.json").write_text(json.dumps(
        {"stages": timings, "scale": args.scale, "total_s": round(sum(timings.values()), 1)},
        indent=2))
    print("\n━━ timings " + "━" * 44)
    for s, sec in timings.items():
        print(f"  {s:<10} {sec:>7.1f}s")
    print(f"  {'TOTAL':<10} {sum(timings.values()):>7.1f}s")


if __name__ == "__main__":
    main()
