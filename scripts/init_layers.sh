#!/usr/bin/env bash
set -euo pipefail

docker exec dw-namenode hdfs dfs -mkdir -p /warehouse/{ods,dwd,dws,ads} /data/raw
docker exec dw-namenode hdfs dfs -chmod -R 777 /warehouse /data/raw

docker exec dw-spark /opt/bitnami/spark/bin/spark-sql -e '
CREATE DATABASE IF NOT EXISTS ods;
CREATE DATABASE IF NOT EXISTS dwd;
CREATE DATABASE IF NOT EXISTS dws;
CREATE DATABASE IF NOT EXISTS ads;
'

echo "Created HDFS layer directories and Hive databases."

