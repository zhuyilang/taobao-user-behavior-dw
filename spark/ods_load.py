"""Load the headerless public UserBehavior CSV into the ODS partitioned table."""

import argparse
import os

from pyspark.sql import functions as F

from common import SOURCE_SCHEMA, batch_id, spark_session, write_hive_table


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=os.getenv("INPUT", "hdfs://namenode:9000/data/raw/UserBehavior_10m.csv"))
    args = parser.parse_args()

    spark = spark_session("taobao-ods-load")
    source = (
        spark.read.option("header", "false")
        .option("mode", "PERMISSIVE")
        .schema(SOURCE_SCHEMA)
        .csv(args.input)
    )
    loaded = (
        source.withColumn("event_time", F.to_timestamp(F.from_unixtime("ts")))
        .withColumn("dt", F.date_format("event_time", "yyyy-MM-dd"))
        .withColumn("hr", F.date_format("event_time", "HH"))
        .withColumn("ingest_time", F.current_timestamp())
        .withColumn("batch_id", F.lit(batch_id()))
    )
    write_hive_table(
        loaded,
        "ods.ods_user_behavior_log",
        "ods",
        "user_behavior",
        partitions=["dt", "hr"],
    )
    spark.sql("MSCK REPAIR TABLE ods.ods_user_behavior_log")
    print(f"ODS rows loaded: {loaded.count():,}")
    spark.stop()


if __name__ == "__main__":
    main()

