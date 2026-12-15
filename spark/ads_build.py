"""Publish dashboard-oriented ADS tables to Hive and MySQL."""

from pyspark.sql import Window, functions as F

from common import spark_session, write_hive_table, write_mysql_table


def publish(spark, frame, name: str) -> None:
    write_hive_table(frame, f"ads.{name}", "ads", name)
    write_mysql_table(spark, frame, name)


def main() -> None:
    spark = spark_session("taobao-ads-build")
    traffic = spark.table("dws.dws_traffic_1d")
    funnel = spark.table("dws.dws_funnel_1d")
    t = traffic.alias("t")
    f = funnel.alias("f")
    overview = t.join(f, F.col("t.dt") == F.col("f.dt"), "left").select(
        F.col("t.dt").alias("dt"),
        F.col("t.day_name").alias("day_name"),
        F.col("t.is_weekend").alias("is_weekend"),
        F.col("t.pv").alias("pv"),
        F.col("t.uv").alias("uv"),
        F.col("t.pv_uv").alias("pv_uv"),
        F.col("t.cart_events").alias("cart_events"),
        F.col("t.fav_events").alias("fav_events"),
        F.col("t.buy_events").alias("buy_events"),
        F.col("f.buyer_uv").alias("buyer_uv"),
        F.col("f.pv_to_cart_rate").alias("pv_to_cart_rate"),
        F.col("f.pv_to_fav_rate").alias("pv_to_fav_rate"),
        F.col("f.buyer_to_pv_rate").alias("buyer_to_pv_rate"),
        F.col("f.page_view_uv").alias("page_view_uv"),
        F.col("f.cart_uv").alias("cart_uv"),
        F.col("f.fav_uv").alias("fav_uv"),
    )
    publish(spark, overview, "ads_daily_overview")

    category = spark.table("dws.dws_category_1d").drop("category_sk")
    category_rank = Window.partitionBy("dt").orderBy(F.col("pv").desc(), F.col("category_id"))
    category_top = category.withColumn("rank", F.row_number().over(category_rank)).filter(F.col("rank") <= 20)
    publish(spark, category_top, "ads_category_report")

    item = spark.table("dws.dws_item_1d").drop("item_sk")
    item_rank = Window.partitionBy("dt").orderBy(F.col("pv").desc(), F.col("item_id"))
    item_top = item.withColumn("rank", F.row_number().over(item_rank)).filter(F.col("rank") <= 20)
    publish(spark, item_top, "ads_item_rank")

    hourly = spark.table("dws.dws_traffic_hourly")
    publish(spark, hourly, "ads_hourly_heatmap")

    retention = spark.table("dws.dws_user_retention")
    publish(spark, retention, "ads_user_retention")

    # Build 1-to-7 day retention curve from the small cohort summary table (valid per-cohort points + weighted avg)
    offset_specs = [
        (1, "第1日", "next_day_users", "next_day_rate"),
        (2, "第2日", "day2_users", "day2_rate"),
        (3, "第3日", "day3_users", "day3_rate"),
        (4, "第4日", "day4_users", "day4_rate"),
        (5, "第5日", "day5_users", "day5_rate"),
        (6, "第6日", "day6_users", "day6_rate"),
        (7, "第7日", "day7_users", "day7_rate"),
    ]
    retention_rows = retention.collect()
    curve_rows = []
    agg_totals = {offset: [0, 0, label] for offset, label, _, _ in offset_specs}
    for row in retention_rows:
        cohort_label = str(row["cohort_dt"])
        cohort_users = int(row["cohort_users"] or 0)
        for offset_day, day_label, user_col, rate_col in offset_specs:
            rate = row[rate_col]
            if rate is not None:
                retained = int(row[user_col] or 0)
                curve_rows.append((cohort_label, offset_day, day_label, cohort_users, retained, float(rate)))
                agg_totals[offset_day][0] += cohort_users
                agg_totals[offset_day][1] += retained
    for offset_day, (total_users, total_retained, day_label) in sorted(agg_totals.items()):
        if total_users > 0:
            weighted_rate = round(total_retained / total_users, 6)
            curve_rows.append(("整体加权平均", offset_day, day_label, total_users, total_retained, float(weighted_rate)))
    retention_curve = spark.createDataFrame(
        curve_rows,
        ["cohort_label", "offset_day", "day_label", "cohort_users", "retained_users", "retention_rate"],
    )
    publish(spark, retention_curve, "ads_retention_curve")

    observed_end = spark.table("dwd.dim_date").agg(F.max("date_key").alias("max_dt")).first()["max_dt"]
    user_activity = (
        spark.table("dws.dws_user_1d")
        .groupBy("user_id")
        .agg(
            F.max("dt").alias("last_active_dt"),
            F.sum("pv_events").cast("long").alias("pv_events"),
            F.sum("cart_events").cast("long").alias("cart_events"),
            F.sum("fav_events").cast("long").alias("fav_events"),
            F.sum("buy_events").cast("long").alias("buy_events"),
        )
        .withColumn("recency_days", F.datediff(F.to_date(F.lit(observed_end)), F.to_date("last_active_dt")))
        .withColumn(
            "segment",
            F.when((F.col("buy_events") > 0) & (F.col("recency_days") <= 1), "近期购买")
            .when(F.col("buy_events") > 0, "有购买记录")
            .when((F.col("cart_events") + F.col("fav_events")) > 0, "有意向未购买")
            .otherwise("仅浏览"),
        )
    )
    publish(spark, user_activity, "ads_user_segment")

    # Overall behavior funnel summary joined with dim_behavior
    fact = spark.table("dwd.dwd_fact_user_behavior").alias("f")
    dim_behavior = spark.table("dwd.dim_behavior").alias("db")
    behavior_agg = (
        fact.join(dim_behavior, F.col("f.behavior_sk") == F.col("db.behavior_sk"), "inner")
        .groupBy(F.col("db.funnel_step"), F.col("db.behavior_type"), F.col("db.behavior_name"))
        .agg(
            F.sum("f.event_cnt").cast("long").alias("event_count"),
            F.countDistinct("f.user_sk").cast("long").alias("user_count"),
        )
    )
    pv_users_row = behavior_agg.filter(F.col("behavior_type") == "pv").select("user_count").first()
    pv_users = pv_users_row["user_count"] if pv_users_row else 0
    funnel_summary = behavior_agg.withColumn(
        "conversion_from_pv",
        F.when(F.lit(pv_users) > 0, F.round(F.col("user_count") / F.lit(pv_users), 6)).otherwise(0.0),
    )
    publish(spark, funnel_summary, "ads_funnel_summary")

    print("ADS dashboard tables published to Hive and MySQL")
    spark.stop()


if __name__ == "__main__":
    main()
