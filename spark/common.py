"""Shared Spark helpers for the Taobao behavior warehouse."""

import os
import re
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
)


SOURCE_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("item_id", StringType(), True),
        StructField("category_id", StringType(), True),
        StructField("behavior_type", StringType(), True),
        StructField("ts", LongType(), True),
    ]
)

EVENT_COLUMNS = ["user_id", "item_id", "category_id", "behavior_type", "ts", "event_time", "dt", "hr"]


def spark_session(app_name: str) -> SparkSession:
    session = (
        SparkSession.builder.appName(app_name)
        .enableHiveSupport()
        .config("spark.sql.session.timeZone", os.getenv("WAREHOUSE_TIMEZONE", "Asia/Shanghai"))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return session


def write_hive_table(df: DataFrame, table: str, layer: str, name: str, partitions=None) -> None:
    if not re.fullmatch(r"(?:ods|dwd|dws|ads)\.[a-zA-Z0-9_]+", table):
        raise ValueError(f"Unsafe Hive table name: {table}")
    base = os.getenv("WAREHOUSE_ROOT", "hdfs://namenode:9000/warehouse")
    path = f"{base.rstrip('/')}/{layer}/{name}"
    target_df = df.repartition(*partitions) if partitions else df
    writer = target_df.write.mode("overwrite").format("parquet").option("path", path)
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer.saveAsTable(table)


def mysql_options() -> dict:
    return {
        "url": os.getenv("MYSQL_JDBC_URL", "jdbc:mysql://mysql:3306/dw_ads?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"),
        "user": os.getenv("MYSQL_USER", "dw"),
        "password": os.getenv("MYSQL_PASSWORD", "dw123456"),
        "driver": "com.mysql.cj.jdbc.Driver",
    }


def truncate_mysql_table(spark: SparkSession, table: str) -> None:
    if not re.fullmatch(r"[a-zA-Z0-9_]+", table):
        raise ValueError(f"Unsafe MySQL table name: {table}")
    options = mysql_options()
    conn = spark._jvm.java.sql.DriverManager.getConnection(
        options["url"], options["user"], options["password"]
    )
    try:
        statement = conn.createStatement()
        try:
            statement.execute(f"TRUNCATE TABLE `{table}`")
        finally:
            statement.close()
    finally:
        conn.close()


def write_mysql_table(spark: SparkSession, df: DataFrame, table: str, replace=True) -> None:
    if not re.fullmatch(r"[a-zA-Z0-9_]+", table):
        raise ValueError(f"Unsafe MySQL table name: {table}")
    if replace:
        truncate_mysql_table(spark, table)
    df.write.format("jdbc").options(**mysql_options()).option("dbtable", table).mode("append").save()


def mysql_available(spark: SparkSession) -> bool:
    try:
        conn = spark._jvm.java.sql.DriverManager.getConnection(
            mysql_options()["url"], mysql_options()["user"], mysql_options()["password"]
        )
        conn.close()
        return True
    except Exception:
        return False


def batch_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

