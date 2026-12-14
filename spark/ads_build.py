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
