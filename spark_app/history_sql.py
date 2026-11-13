"""Batch analytics over the Parquet lake with Spark SQL (historical comparison, BI)"""
from pyspark.sql import SparkSession

from common import config

QUERIES ={
    "row_count_per_symbol": """
        SELECT symbol, COUNT(*) AS bars, MIN(ts_utc) AS first bar, MAX(ts_utc) AS last_bar
        FROM stock_bars_lake GROUP BY symbol ORDER BY symbol""",
    "daily_ohlcv": """
        SELECT symbol, trade_date,
                MIN_BY(open, ts_utc) AS open, MAX(high) AS high,
                MIN(low)             AS low,  MAX_BY(close, ts_utc) AS close,
                SUM(volume)          AS volume
        FROM stock_bars_lake GROUP BY symbol, trade_date, ORDER BY symbol, trade_date""",
    "volume_spikes_3x": """
        WITH v AS (
            SELECT symbol, ts_utc, volume,
                AVG(volume) OVER (PARTITION BY symbol ORDER BY ts_utc
                                    ROWS BETWEEN 60 PRECEDING AND 1 PRECEDING) AS avg_vol
            FROM stock_bars_lake)
        SELECT * FROM v WHERE avg_vol > 0 AND volume > 3 * avg_vol ORDER BY ts_utc DESC LIMIT 50""",
}


def main():
    spark = (SparkSession.builder.appName("stock-history").master("local[*]")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.read.parquet(str(config.BRONZE_PATH)).createOrReplaceTempView("stock_bars_raw")
    # The lake is append-only: in poll mode the same 1 min bar arrives several times
    # Keep the newest version of every (symbol, bar) before analysing.
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW stock_bars_lake AS
        SELECT symbol, ts_utc, trade_date, open, high, low, close, volume, prev_close, source, kafka_ts
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol, ts_utc ORDER BY kafka_ts DESC) AS rn
            FROM stock_bars_raw) WHERE rn = 1""")
    for name, sql in QUERIES.items():
        print(f"\n=== {name} ===")
        spark.sql(sql).show(20, truncate=False)


if __name__ == "__main__":
    main()
    