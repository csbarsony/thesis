"""Kafka -> Spark Structured Streaming -> (Parquet lake + PostgreSQL serving layer).

- Spark-Kafka pipeline : readStream.format("kafka") subscribes to the topic
- Schema definition    : binary `value` -> string -> from_json(SCHEMA)
- Writing the stream   : two independent queries with their own checkpoints
        Q1 "lake"   : append to Parquet, paritioned by symbol/date
                        (exactly-once file sink, queryable with Spark SQL)
        Q2 "serving": foreachBatch -> UPSERT into Postgre + indicator
                        recomputation; Power BI reads this via DirectQuery

Run: python -m spark_app.stream_processor
"""
from __future__ import annotations

import logging
import os
import sys

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import pyspark
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import function as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField, StructType)

from common import config
from common.indicators import compute_all

log = logging.getLogger("spark_app")

# schema
SCHEMA = StructType([
    StructField("symbol", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("open", DoubleType()),
    StructField("high", DoubleType()),
    StructField("low", DoubleType()),
    StructField("close", DoubleType()),
    StructField("volume", LongType()),
    StructField("prev_close", DoubleType()),
    StructField("source", StringType()),
])


def kafka_package() -> str:
    """Connector coordinates must match the installed Spark + Scala version"""
    ver = pyspark.__version__.split("+")[0]
    scala = "2.13" if int(ver.split(".")[0]) >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{ver}"


def build_spark() -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return (SparkSession.builder
            .appName("stock-stream")
            .master("local[*]")
            .config("spark.jars.packages", kafka_package())
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.warehouse.dir", str(config.DATA_DIR / "warehouse"))
            .getOrCreate())


# pipeline
def read_kafka(spark: SparkSession) -> DataFrame:
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
           .option("subscribe", config.KAFKA_TOPIC)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load())

    parsed = (raw
              .select(F.col("value").cast("string").alias("json"),
                      F.col("timestamp").alias("kafka_ts"))
              .select(F.from_json("json", SCHEMA).alias("d"), "kafka_ts")
              .select("d.*", "kafka_ts"))

    return (parsed
            .withColumn("ts_utc", F.to_timestamp("timestamp"))
            .drop("timestamp")
            .filter(F.col("sysmbol").isNotNull() & F.col("ts_utc").isNotNull()
                    & F.col("close").isNotNull())
            .withColumn("trade_date", F.to_date("ts_utc")))
    
