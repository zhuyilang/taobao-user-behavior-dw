"""Run cross-layer and star-schema data quality checks and persist PASS/FAIL results."""

import argparse
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common import mysql_available, spark_session, write_hive_table, write_mysql_table
from dim_defs import SUPPORTED_BEHAVIORS


def check(name, layer, expected, actual, passed):
    return (layer, name, "PASS" if passed else "FAIL", str(expected), str(actual))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=os.getenv("INPUT", "hdfs://namenode:9000/data/raw/UserBehavior_10m.csv"))
    args = parser.parse_args()

    spark = spark_session("taobao-data-quality")
    ods = spark.table("ods.ods_user_behavior_log")
    dwd = spark.table("dwd.dwd_fact_user_behavior")
    dws_traffic = spark.table("dws.dws_traffic_1d")

    source_rows = spark.read.option("header", "false").csv(args.input).count()
    ods_rows = ods.count()

    null_keys = dwd.filter(
        F.col("date_sk").isNull()
        | F.col("hour_sk").isNull()
        | F.col("user_sk").isNull()
        | F.col("item_sk").isNull()
        | F.col("category_sk").isNull()
        | F.col("behavior_sk").isNull()
        | F.col("user_id").isNull()
        | F.col("item_id").isNull()
        | F.col("category_id").isNull()
        | F.col("ts").isNull()
    ).count()

    unsupported = dwd.filter(~F.col("behavior_type").isin(*SUPPORTED_BEHAVIORS)).count()
    duplicate_groups = (
        dwd.groupBy("user_id", "item_id", "behavior_type", "ts")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    orphan_fk = (
        dwd.join(spark.table("dwd.dim_date"), "date_sk", "left_anti").count()
        + dwd.join(spark.table("dwd.dim_time_hour"), "hour_sk", "left_anti").count()
        + dwd.join(spark.table("dwd.dim_user"), "user_sk", "left_anti").count()
        + dwd.join(spark.table("dwd.dim_item"), "item_sk", "left_anti").count()
        + dwd.join(spark.table("dwd.dim_category"), "category_sk", "left_anti").count()
        + dwd.join(spark.table("dwd.dim_behavior"), "behavior_sk", "left_anti").count()
    )

    dwd_pv = dwd.filter(F.col("behavior_type") == "pv").count()
    dws_pv = dws_traffic.agg(F.coalesce(F.sum("pv"), F.lit(0)).alias("pv")).first()["pv"]
    ads_overview_rows = spark.table("ads.ads_daily_overview").count()
    ads_funnel_rows = spark.table("ads.ads_funnel_summary").count()

    results = [
        check("ods_matches_source_rows", "ODS", source_rows, ods_rows, source_rows == ods_rows),
        check("dwd_null_keys", "DWD", 0, null_keys, null_keys == 0),
        check("dwd_duplicate_business_keys", "DWD", 0, duplicate_groups, duplicate_groups == 0),
        check("dwd_unsupported_behavior", "DWD", 0, unsupported, unsupported == 0),
        check("dwd_star_schema_orphan_fks", "DWD", 0, orphan_fk, orphan_fk == 0),
        check("dws_pv_matches_dwd_pv_events", "DWS", dwd_pv, dws_pv, dwd_pv == dws_pv),
        check("ads_daily_overview_has_rows", "ADS", "> 0", ads_overview_rows, ads_overview_rows > 0),
        check("ads_funnel_summary_has_rows", "ADS", "> 0", ads_funnel_rows, ads_funnel_rows > 0),
    ]
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    result_df = spark.createDataFrame(
        [(run_id, *row) for row in results],
        ["run_id", "layer", "check_name", "status", "expected", "actual"],
    ).withColumn("checked_at", F.current_timestamp())
    write_hive_table(result_df, "ads.ads_dq_result", "ads", "dq_result")
    if mysql_available(spark):
        write_mysql_table(spark, result_df, "dq_result", replace=False)

    for row in results:
        print(" | ".join(row))
    failures = [row for row in results if row[2] != "PASS"]
    spark.stop()
    if failures:
        raise SystemExit(f"{len(failures)} data-quality check(s) failed")


if __name__ == "__main__":
    main()
