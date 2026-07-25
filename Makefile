# ═══════════════════════════════════════════════════════════════════════
# spark-clickstream-lakehouse — 常用入口 / common entry points
# 前置要求 / prereqs: Python 3.10+, Java 17/21 (session.py 会自动探测 JAVA_HOME)
# ═══════════════════════════════════════════════════════════════════════
PY := .venv/bin/python

.PHONY: setup generate pipeline quality ml test notebooks clean

setup:            ## 建环境装依赖 / create venv & install deps
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -r requirements.txt
	.venv/bin/pip install -e .

generate:         ## 只生成原始数据 / generate raw data only
	$(PY) -m lakehouse.run_pipeline --stage generate --scale full

pipeline:         ## 端到端全量流水线 / full end-to-end pipeline
	$(PY) -m lakehouse.run_pipeline --stage all --scale full

quality:          ## 单跑数据质量校验 / data-quality checks only
	$(PY) -m lakehouse.run_pipeline --stage quality

ml:               ## 单跑流失模型 / churn model only
	$(PY) -m lakehouse.run_pipeline --stage ml

test:             ## pytest 全套 / the pytest suite
	$(PY) -m pytest

notebooks:        ## 顺序执行全部 notebook / execute all notebooks in order
	cd notebooks && for nb in 0*.ipynb; do \
		../.venv/bin/jupyter nbconvert --to notebook --execute --inplace $$nb || exit 1; \
	done

clean:            ## 清掉数据湖与运行残留 / wipe the lake & run litter
	rm -rf data derby.log metastore_db spark-warehouse
