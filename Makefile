.PHONY: up down logs ps setup bronze-2023 silver test dbt-build
up:
	docker compose up -d
down:
	docker compose down
logs:
	docker compose logs -f --tail=100
ps:
	docker compose ps

setup:
	python3 -m venv .venv && .venv/bin/pip install -r requirements.txt pyarrow
bronze-2023:
	set -a; . ./.env; set +a; .venv/bin/python ingestion/download.py --dataset yellow --year 2023 --zones

PKGS=io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262
# usage: make silver Y=2023 M=1
silver:
	docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
	  --conf spark.jars.ivy=/tmp/ivy --conf spark.executor.memory=3g --conf spark.driver.memory=1g \
	  --packages $(PKGS) \
	  /opt/jobs/bronze_to_silver.py --year $(Y) --month $(M)

test:
	docker compose exec -T spark-master bash /opt/tests/run_tests.sh

dbt-build:
	set -a; . ./.env; set +a; cd dbt && ../.venv/bin/dbt build --profiles-dir .
