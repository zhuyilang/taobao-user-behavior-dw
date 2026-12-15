"""Build reusable DWS subject-area aggregates from the DWD star schema."""

from pyspark.sql import functions as F

from common import spark_session, write_hive_table


def event_count(name: str, behavior: str):
    return F.sum(F.when(F.col("f.behavior_type") == behavior, F.col("f.event_cnt")).otherwise(0)).cast("long").alias(name)


def user_count(name: str, behavior: str):
    return F.countDistinct(F.when(F.col("f.behavior_type") == behavior, F.col("f.user_sk"))).cast("long").alias(name)


def main() -> None:
    spark = spark_session("taobao-dws-build")
    fact = spark.table("dwd.dwd_fact_user_behavior").alias("f")
    dim_date = spark.table("dwd.dim_date").alias("dd")
    dim_hour = spark.table("dwd.dim_time_hour").alias("dh")
    dim_user = spark.table("dwd.dim_user").alias("du")

    # 1. Daily traffic subject (joins dim_date)
    traffic = (
        fact.join(F.broadcast(dim_date), F.col("f.date_sk") == F.col("dd.date_sk"), "inner")
        .groupBy(F.col("dd.date_key").alias("dt"), F.col("dd.day_name"), F.col("dd.is_weekend"))
        .agg(
            event_count("pv", "pv"),
            user_count("uv", "pv"),
            event_count("cart_events", "cart"),
            event_count("fav_events", "fav"),
            event_count("buy_events", "buy"),
            user_count("buyer_uv", "buy"),
        )
        .withColumn("pv_uv", F.when(F.col("uv") > 0, F.round(F.col("pv") / F.col("uv"), 4)).otherwise(0.0))
    )
    write_hive_table(traffic, "dws.dws_traffic_1d", "dws", "traffic_1d", ["dt"])

    # 2. Daily funnel subject
    funnel = (
        fact.groupBy(F.col("f.dt").alias("dt"))
        .agg(
            user_count("page_view_uv", "pv"),
            user_count("cart_uv", "cart"),
            user_count("fav_uv", "fav"),
            user_count("buyer_uv", "buy"),
        )
        .withColumn(
            "pv_to_cart_rate",
            F.when(F.col("page_view_uv") > 0, F.round(F.col("cart_uv") / F.col("page_view_uv"), 6)).otherwise(0.0),
        )
        .withColumn(
            "pv_to_fav_rate",
            F.when(F.col("page_view_uv") > 0, F.round(F.col("fav_uv") / F.col("page_view_uv"), 6)).otherwise(0.0),
        )
        .withColumn(
            "buyer_to_pv_rate",
            F.when(F.col("page_view_uv") > 0, F.round(F.col("buyer_uv") / F.col("page_view_uv"), 6)).otherwise(0.0),
        )
    )
    write_hive_table(funnel, "dws.dws_funnel_1d", "dws", "funnel_1d", ["dt"])

    # 3. Daily category subject
    category = (
        fact.groupBy(F.col("f.dt").alias("dt"), F.col("f.category_sk"), F.col("f.category_id"))
        .agg(
            event_count("pv", "pv"),
            user_count("pv_uv", "pv"),
            event_count("cart_events", "cart"),
            user_count("cart_uv", "cart"),
            event_count("fav_events", "fav"),
            user_count("fav_uv", "fav"),
            event_count("buy_events", "buy"),
            user_count("buyer_uv", "buy"),
        )
        .withColumn(
            "buyer_to_pv_rate",
            F.when(F.col("pv_uv") > 0, F.round(F.col("buyer_uv") / F.col("pv_uv"), 6)).otherwise(0.0),
        )
    )
    write_hive_table(category, "dws.dws_category_1d", "dws", "category_1d", ["dt"])

    # 4. Daily item subject
    items = fact.groupBy(
        F.col("f.dt").alias("dt"),
        F.col("f.item_sk"),
        F.col("f.item_id"),
        F.col("f.category_id"),
    ).agg(
        event_count("pv", "pv"),
        user_count("pv_uv", "pv"),
        event_count("buy_events", "buy"),
        user_count("buyer_uv", "buy"),
    )
    write_hive_table(items, "dws.dws_item_1d", "dws", "item_1d", ["dt"])

    # 5. Hourly traffic subject (joins dim_time_hour)
    hourly = (
        fact.join(F.broadcast(dim_hour), F.col("f.hour_sk") == F.col("dh.hour_sk"), "inner")
        .groupBy(F.col("f.dt").alias("dt"), F.col("dh.hr"), F.col("dh.time_period"))
        .agg(
            event_count("pv", "pv"),
            user_count("uv", "pv"),
            event_count("cart_events", "cart"),
            event_count("fav_events", "fav"),
            event_count("buy_events", "buy"),
            user_count("buyer_uv", "buy"),
        )
    )
    write_hive_table(hourly, "dws.dws_traffic_hourly", "dws", "traffic_hourly", ["dt"])

    # 6. Daily user subject
    user_daily = fact.groupBy(
        F.col("f.dt").alias("dt"),
        F.col("f.user_sk"),
        F.col("f.user_id"),
    ).agg(
        event_count("pv_events", "pv"),
        event_count("cart_events", "cart"),
        event_count("fav_events", "fav"),
        event_count("buy_events", "buy"),
        F.sum("f.event_cnt").cast("long").alias("total_events"),
    )
    write_hive_table(user_daily, "dws.dws_user_1d", "dws", "user_1d", ["dt"])

    # 7. Full 1-to-7 day Cohort retention (reuses dim_user.first_active_dt and dws_user_1d)
    user_1d = spark.table("dws.dws_user_1d").select(
        "user_sk", F.to_date("dt").alias("active_date")
    )
    observed_end = user_1d.agg(F.max("active_date").alias("observed_end")).first()["observed_end"]
    cohort_flags = (
        dim_user.select(
            F.col("du.user_sk"),
            F.col("du.first_active_dt").alias("cohort_dt"),
            F.to_date("du.first_active_dt").alias("cohort_date"),
        )
        .join(user_1d, on="user_sk", how="left")
        .select(
            "cohort_dt",
            "cohort_date",
            "user_sk",
            (F.col("active_date") == F.date_add(F.col("cohort_date"), 1)).alias("is_day1"),
            (F.col("active_date") == F.date_add(F.col("cohort_date"), 2)).alias("is_day2"),
            (F.col("active_date") == F.date_add(F.col("cohort_date"), 3)).alias("is_day3"),
            (F.col("active_date") == F.date_add(F.col("cohort_date"), 4)).alias("is_day4"),
            (F.col("active_date") == F.date_add(F.col("cohort_date"), 5)).alias("is_day5"),
            (F.col("active_date") == F.date_add(F.col("cohort_date"), 6)).alias("is_day6"),
            (F.col("active_date") == F.date_add(F.col("cohort_date"), 7)).alias("is_day7"),
        )
    )
    retention = (
        cohort_flags.groupBy("cohort_dt")
        .agg(
            F.countDistinct("user_sk").cast("long").alias("cohort_users"),
            F.countDistinct(F.when(F.col("is_day1"), F.col("user_sk"))).cast("long").alias("next_day_users"),
            F.countDistinct(F.when(F.col("is_day2"), F.col("user_sk"))).cast("long").alias("day2_users"),
            F.countDistinct(F.when(F.col("is_day3"), F.col("user_sk"))).cast("long").alias("day3_users"),
            F.countDistinct(F.when(F.col("is_day4"), F.col("user_sk"))).cast("long").alias("day4_users"),
            F.countDistinct(F.when(F.col("is_day5"), F.col("user_sk"))).cast("long").alias("day5_users"),
            F.countDistinct(F.when(F.col("is_day6"), F.col("user_sk"))).cast("long").alias("day6_users"),
            F.countDistinct(F.when(F.col("is_day7"), F.col("user_sk"))).cast("long").alias("day7_users"),
        )
        .withColumn("next_day_complete", F.to_date("cohort_dt") <= F.date_sub(F.lit(observed_end), 1))
        .withColumn("day3_complete", F.to_date("cohort_dt") <= F.date_sub(F.lit(observed_end), 3))
        .withColumn("day7_complete", F.to_date("cohort_dt") <= F.date_sub(F.lit(observed_end), 7))
    )
    for offset, user_col, rate_col in [
        (1, "next_day_users", "next_day_rate"),
        (2, "day2_users", "day2_rate"),
        (3, "day3_users", "day3_rate"),
        (4, "day4_users", "day4_rate"),
        (5, "day5_users", "day5_rate"),
        (6, "day6_users", "day6_rate"),
        (7, "day7_users", "day7_rate"),
    ]:
        retention = retention.withColumn(
            rate_col,
            F.when(
                (F.to_date("cohort_dt") <= F.date_sub(F.lit(observed_end), offset))
                & (F.col("cohort_users") > 0),
                F.round(F.col(user_col) / F.col("cohort_users"), 6),
            ).otherwise(F.lit(None).cast("double")),
        )
    write_hive_table(retention, "dws.dws_user_retention", "dws", "user_retention")

    print("DWS daily, hourly, category, item, user and retention aggregates built")
    spark.stop()


if __name__ == "__main__":
    main()
