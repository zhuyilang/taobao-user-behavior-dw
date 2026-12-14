"""Clean ODS events and build DWD star schema (conformed dimensions + transaction fact)."""

import argparse

from pyspark.sql import functions as F

from common import spark_session, write_hive_table
from dim_defs import (
    BEHAVIOR_DIM_ROWS,
    DAY_OF_WEEK_NAMES,
    DEFAULT_MAX_DATE,
    DEFAULT_MIN_DATE,
    SUPPORTED_BEHAVIORS,
    build_hour_dim_rows,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--min-date", default=DEFAULT_MIN_DATE, help="Inclusive minimum event date (yyyy-MM-dd)")
    parser.add_argument("--max-date", default=DEFAULT_MAX_DATE, help="Inclusive maximum event date (yyyy-MM-dd)")
    parser.add_argument("--disable-date-filter", action="store_true", help="Keep all dates regardless of min/max window")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = spark_session("taobao-dwd-build")
    ods = spark.table("ods.ods_user_behavior_log")

    valid = ods.filter(
        F.col("user_id").isNotNull()
        & F.col("item_id").isNotNull()
        & F.col("category_id").isNotNull()
        & F.col("ts").isNotNull()
        & F.col("dt").isNotNull()
        & F.col("hr").isNotNull()
        & F.col("behavior_type").isin(*SUPPORTED_BEHAVIORS)
    )
    if not args.disable_date_filter:
        valid = valid.filter((F.col("dt") >= args.min_date) & (F.col("dt") <= args.max_date))

    deduped = valid.dropDuplicates(["user_id", "item_id", "behavior_type", "ts"]).cache()

    # 1. Date dimension (dim_date)
    day_name_map = F.create_map(*[item for k, v in DAY_OF_WEEK_NAMES.items() for item in (F.lit(k), F.lit(v))])
    date_dim = (
        deduped.select("dt")
        .distinct()
        .withColumn("calendar_date", F.to_date("dt"))
        .select(
            F.date_format("calendar_date", "yyyyMMdd").cast("int").alias("date_sk"),
            F.col("dt").alias("date_key"),
            F.col("calendar_date"),
            F.year("calendar_date").alias("calendar_year"),
            F.quarter("calendar_date").alias("calendar_quarter"),
            F.month("calendar_date").alias("calendar_month"),
            F.date_format("calendar_date", "yyyy-MM").alias("year_month"),
            F.weekofyear("calendar_date").alias("week_of_year"),
            F.dayofmonth("calendar_date").alias("day_of_month"),
            F.dayofweek("calendar_date").alias("day_of_week"),
            day_name_map[F.dayofweek("calendar_date")].alias("day_name"),
            F.dayofweek("calendar_date").isin(1, 7).alias("is_weekend"),
        )
    )
    write_hive_table(date_dim, "dwd.dim_date", "dwd", "dim_date")

    # 2. Hour/time-period dimension (dim_time_hour)
    hour_dim = spark.createDataFrame(
        build_hour_dim_rows(),
        ["hour_sk", "hr", "time_period"],
    ).withColumn("hour_sk", F.col("hour_sk").cast("int"))
    write_hive_table(hour_dim, "dwd.dim_time_hour", "dwd", "dim_time_hour")

    # 3. Behavior dimension (dim_behavior)
    behavior_dim = (
        spark.createDataFrame(
            BEHAVIOR_DIM_ROWS,
            ["behavior_sk", "behavior_type", "behavior_name", "funnel_step"],
        )
        .withColumn("behavior_sk", F.col("behavior_sk").cast("int"))
        .withColumn("funnel_step", F.col("funnel_step").cast("int"))
    )
    write_hive_table(behavior_dim, "dwd.dim_behavior", "dwd", "dim_behavior")

    # 4. Category dimension (dim_category)
    category_dim = (
        deduped.groupBy("category_id")
        .agg(F.countDistinct("item_id").cast("long").alias("item_count"))
        .withColumn("category_sk", (F.monotonically_increasing_id() + 1).cast("long"))
        .select("category_sk", "category_id", "item_count")
    )
    write_hive_table(category_dim, "dwd.dim_category", "dwd", "dim_category")
    category_lookup = spark.table("dwd.dim_category").select("category_id", "category_sk")

    # 5. Item dimension (dim_item)
    item_dim = (
        deduped.groupBy("item_id")
        .agg(
            F.min("category_id").alias("category_id"),
            F.countDistinct("category_id").cast("long").alias("source_category_count"),
        )
        .join(category_lookup, on="category_id", how="left")
        .withColumn("item_sk", (F.monotonically_increasing_id() + 1).cast("long"))
        .select("item_sk", "item_id", "category_sk", "category_id", "source_category_count")
    )
    write_hive_table(item_dim, "dwd.dim_item", "dwd", "dim_item")
    item_lookup = spark.table("dwd.dim_item").select("item_id", "item_sk")

    # 6. User dimension (dim_user)
    user_dim = (
        deduped.groupBy("user_id")
        .agg(
            F.min("dt").alias("first_active_dt"),
            F.max("dt").alias("last_active_dt"),
            F.countDistinct("dt").cast("long").alias("active_days"),
        )
        .withColumn("user_sk", (F.monotonically_increasing_id() + 1).cast("long"))
        .select("user_sk", "user_id", "first_active_dt", "last_active_dt", "active_days")
    )
    write_hive_table(user_dim, "dwd.dim_user", "dwd", "dim_user")
    user_lookup = spark.table("dwd.dim_user").select("user_id", "user_sk")

    # 7. Star-schema transaction fact table (dwd_fact_user_behavior)
    date_lookup = spark.table("dwd.dim_date").select("date_key", "date_sk")
    hour_lookup = spark.table("dwd.dim_time_hour").select("hr", "hour_sk")
    behavior_lookup = spark.table("dwd.dim_behavior").select("behavior_type", "behavior_sk")

    fact = (
        deduped.alias("f")
        .join(F.broadcast(date_lookup).alias("dd"), F.col("f.dt") == F.col("dd.date_key"), "inner")
        .join(F.broadcast(hour_lookup).alias("dh"), F.col("f.hr") == F.col("dh.hr"), "inner")
        .join(user_lookup.alias("du"), F.col("f.user_id") == F.col("du.user_id"), "inner")
        .join(item_lookup.alias("di"), F.col("f.item_id") == F.col("di.item_id"), "inner")
        .join(F.broadcast(category_lookup).alias("dc"), F.col("f.category_id") == F.col("dc.category_id"), "inner")
        .join(F.broadcast(behavior_lookup).alias("db"), F.col("f.behavior_type") == F.col("db.behavior_type"), "inner")
        .select(
            F.col("dd.date_sk"),
            F.col("dh.hour_sk"),
            F.col("du.user_sk"),
            F.col("di.item_sk"),
            F.col("dc.category_sk"),
            F.col("db.behavior_sk"),
            F.col("f.user_id"),
            F.col("f.item_id"),
            F.col("f.category_id"),
            F.col("f.behavior_type"),
            F.col("f.ts"),
            F.col("f.event_time"),
            F.lit(1).cast("long").alias("event_cnt"),
            F.col("f.dt"),
            F.col("f.hr"),
        )
    )
    write_hive_table(
        fact,
        "dwd.dwd_fact_user_behavior",
        "dwd",
        "fact_user_behavior",
        partitions=["dt", "hr"],
    )

    fact_count = deduped.count()
    deduped.unpersist()
    print(f"DWD star schema built: {fact_count:,} distinct behavior events")
    spark.stop()


if __name__ == "__main__":
    main()
