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
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import pyspark
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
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


def _validate_windows_hadoop() -> None:
    if os.name != "nt":
        return
    hadoop_home = os.environ.get("HADOOP_HOME")
    winutils = Path(hadoop_home, "bin", "winutils.exe") if hadoop_home else None
    if winutils is None or not winutils.is_file():
        raise RuntimeError(
            "Native Windows Spark requires winutils.exe. Install compatible Hadoop "
            "Windows binaries, set HADOOP_HOME to their directory (containing bin"
            "\\winutils.exe), and add its bin directory to PATH. See the Windows "
            "setup instructions in README.md; alternatively, run Spark in WSL2."
        )


def build_spark() -> SparkSession:
    _validate_windows_hadoop()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark_local_dir = Path(os.environ.get("LOCALAPPDATA", str(config.DATA_DIR))) / "Spark" / "local"
    spark_local_dir.mkdir(parents=True, exist_ok=True)
    return (SparkSession.builder
            .appName("stock-stream")
            .master("local[*]")
            .config("spark.jars.packages", kafka_package())
            .config("spark.local.dir", str(spark_local_dir))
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
            .filter(F.col("symbol").isNotNull() & F.col("ts_utc").isNotNull()
                    & F.col("close").isNotNull())
            .withColumn("trade_date", F.to_date("ts_utc")))
    # No watermark needed: there is no stateful aggregation here. Late / repeated
    # bars are handled by the UPSERT on (symbol, ts_utc) in the serving layer.


# serving layer
UPSERT_BARS = """
INSERT INTO stock_bars (symbol, ts_utc, open, high, low, close, volume, prev_close, source)
VALUES %s
ON CONFLICT (symbol, ts_utc) DO UPDATE SET
    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
    volume = EXCLUDED.volume, prev_close = COALESCE(EXCLUDED.prev_close, stock_bars.prev_close),
    source = EXCLUDED.source, ingested_at = now() AT TIME ZONE 'utc'
"""

UPSERT_IND = """
INSERT INTO stock_indicators (symbol, ts_utc, sma20, rsi14, macd, macd_signal, macd_hist)
VALUES %s
ON CONFLICT (symbol, ts_utc) DO UPDATE SET
    sma20 = EXCLUDED.sma20, rsi14 = EXCLUDED.rsi14, macd = EXCLUDED.macd,
    macd_signal = EXCLUDED.macd_signal, macd_hist = EXCLUDED.macd_hist
    """


def _none_if_nan(v):
    return None if v is None or (isinstance(v, float) and pd.isna(v)) else v


def recompute_indicators(cur, symbol: str, touched_from) -> int:
    cur.execute(
        "SELECT symbol, ts_utc, close FROM stock_bars WHERE symbol = %s "
        "ORDER BY ts_utc DESC LIMIT %s", (symbol, config.INDICATOR_LOOKBACK))
    bars = pd.DataFrame(cur.fetchall(), columns=["symbol", "ts_utc", "close"])
    if bars.empty:
        return 0
    ind = compute_all(bars, config.SMA_PERIOD, config.RSI_PERIOD,
                      config.MACD_FAST, config.MACD_SLOW, config.MACD_SIGNAL)
    ind = ind[ind["ts_utc"] >= touched_from]
    rows = [tuple(_none_if_nan(v) for v in r) for r in
            ind[["symbol", "ts_utc", "sma20", "rsi14", "macd", "macd_signal", "macd_hist"]]
            .itertuples(index=False, name=None)]
    if rows:
        execute_values(cur, UPSERT_IND, rows)
    return len(rows)


def write_serving(batch: DataFrame, batch_id: int) -> None:
    """foreachBatch sink. UPSERTs make it idempotent -> safe on reply after a crash."""
    # keep only the newest version of each (symbol, bar) inside the micro-batch
    w = Window.partitionBy("symbol", "ts_utc").orderBy(F.col("kafka_ts").desc())
    # ts is sent as a UTC string: collect() would otherwise shift native datetimes
    # into the local (Budapest) timezone of the Python process.
    latest = (batch.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
              .select("symbol", F.date_format("ts_utc", "yyyy-MM-dd HH:mm:ss").alias("ts"),
                      "open", "high", "low", "close", "volume", "prev_close", "source"))
    rows = [tuple(r) for r in latest.collect()]
    if not rows:
        return
    rows = [(s, ts, o, h, l, c, int(v or 0), pc, src) for s, ts, o, h, l, c, v, pc, src in rows]

    touched = {}
    for r in rows:
        ts = pd.Timestamp(r[1])
        touched[r[0]] = min(touched.get(r[0], ts), ts)

    with psycopg2.connect(**config.PG) as conn, conn.cursor() as cur:
        execute_values(cur, UPSERT_BARS, rows)
        n_ind = sum(recompute_indicators(cur, sym, ts_from) for sym, ts_from in touched.items())
    log.info("batch %s: %d bars upserted, %d indicator rows, symbols=%s", 
             batch_id, len(rows), n_ind, sorted(touched))


# main
def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    stream = read_kafka(spark)

    lake_q = (stream.writeStream
              .queryName("lake")
              .format("parquet")
              .option("path", str(config.BRONZE_PATH))
              .option("checkpointLocation", str(config.CHECKPOINT_DIR / "lake"))
              .partitionBy("symbol", "trade_date")
              .outputMode("append")
              .trigger(processingTime="30 seconds")     # fewer, larger files
              .start())

    serving_q = (stream.writeStream
                 .queryName("serving")
                 .foreachBatch(write_serving)
                 .option("checkpointLocation", str(config.CHECKPOINT_DIR / "serving"))
                 .trigger(processingTime="5 seconds")   # < 10 s bar size
                 .start())

    log.info("Running queries: %s", [q.name for q in (lake_q, serving_q)])
    try:
        spark.streams.awaitAnyTermination()
    except:
        for q in spark.streams.active:
            q.stop()


if __name__ == "__main__":
    main()