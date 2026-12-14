#!/usr/bin/env bash
set -euo pipefail

INPUT=${INPUT:-hdfs://namenode:9000/data/raw/UserBehavior_10m.csv}
SPARK_SUBMIT=/opt/bitnami/spark/bin/spark-submit
COMMON=(--master 'local[4]' --driver-memory "${SPARK_DRIVER_MEMORY:-4g}" --jars /opt/bitnami/spark/jars/mysql-connector-j-8.0.33.jar)

docker exec dw-spark "$SPARK_SUBMIT" "${COMMON[@]}" /opt/spark-apps/ods_load.py --input "$INPUT"
docker exec dw-spark "$SPARK_SUBMIT" "${COMMON[@]}" /opt/spark-apps/dwd_build.py
docker exec dw-spark "$SPARK_SUBMIT" "${COMMON[@]}" /opt/spark-apps/dws_build.py
docker exec dw-spark "$SPARK_SUBMIT" "${COMMON[@]}" /opt/spark-apps/ads_build.py
docker exec dw-spark "$SPARK_SUBMIT" "${COMMON[@]}" /opt/spark-apps/dq_check.py --input "$INPUT"

