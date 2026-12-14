# Real-time stock data processing - implementation

Yahoo Finance -> Python producer -> **Apache Kafka (KRaft)** -> **Spark Structured Streaming**
-> Parquet lake (Spark SQL) + PostgreSQL serving tables -> **PowerBI** (DirectQuery, 10 s auto refresh)

```
producer/           yfinance -> Kafka (poll | ws mode), 10 s OHLCV bar builder
spark_app/          stream_processor.py (streaming job), history_sql.py (batch Spark SQL)
common/             config, technical indicators (SMA20, RSI14, MACD 12/26/9)
sql/init.sql        serving tables + views for Power Bi
powerbi/            SETUP.md (step-by-step) and measures.dax
notebooks/          Jupyter versions of each step (Vs Code)
tests/              pytest unit tests (indicators, bar aggregation)
```

## Prerequisites
| Component | Version |
|---|---|
| Python | 3.10 - 3.12 | 
| Java | 17 (Spark 4.x needs 17/21; Spark 3.5 also works with 11) |
| Apache Kafka | 4.x, running natively |
| PostgreSQL | 16 or compatible |
| Power BI Desktop | current |

**Windows note:** Spark writes Parquet/checkpoints through Hadoop libraries; on native Windows
you need compatible Hadoop Windows binaries (`winutils.exe` and `hadoop.dll`) and `HADOOP_HOME`.
For example, if they are in `C:\hadoop\bin`, set the variables in PowerShell before starting
Spark:
```powershell
$env:HADOOP_HOME = "F:\hadoop"
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
python -m spark_app.stream_processor
```
The `HADOOP_HOME` directory must contain `bin\winutils.exe`; the Spark startup check reports
an actionable error if it is missing. Running Python/Spark inside **WSL2** (VS Code "WSL"
extension) avoids the Windows Hadoop binaries; Power BI can stay on Windows.

## Run
```bash
python -m venv .venv && source .venv/bin/activate       # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env

# Start native Kafka and PostgreSQL first, then initialize the serving database:
psql -U stocks -d stocks -f sql/init.sql
export KAFKA_HOME=/path/to/kafka
./scripts/create_topic.sh       # topic 'stock-prices', 3 partitions
python -m pytest -q             # unit tests

# terminal 1 - producer
python -m producer.stock_producer --mode ws     # true 10 s bars from Yahoo's live WebSocket
# or: --mode poll                               # 1-min bars re-sent every 10 s

# terminal 2 - Spark steaming job (first start downloads the Kafka connector)
python -m spark_app.stream_processor

# later - historical analysis on the lake
python -m spark_app.history_sql
```
Check the data: `./scripts/consume_debug.sh` (raw Kafka messages) and
`psql -U stocks -d stocks -c "SELECT * FROM v_dashboard ORDER BY ts_utc DESC LIMIT 10;"`.
Then follow `powerbi/SETUP.md`

## Native Kafka install (Kafka 4.x quickstart)
```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
bin/kafka-server-start.sh config/server.properties
```

## Design decisions vs. the plan (worth updating chapter 3)
1. **No ZooKeeper.** Kafka 4.0 removed ZooKeeper;metadata is managed by KRaft inside Kafka.
2. **10-second granularity.** Yahoo's smallest `history()` interval is 1 minute. `ws` mode builds
 real 10 ss OHLCV bars from live ticks; `poll` mode re-sends the forming 1-min bar every 10 s. 
 Ticks only arrive while the market is open - use `UTC-USD` for out-of-hours demos.
3. **Spark is the processing engine, storage is split:** append-only Parquet lake (exactly-once
 file sink, queried with Spark SQL) + PostgreSQL as the serving layer, because Power BI cannot read 
 a streming Spark table directly. Upserts on `(symbol, ts_utc)` make the sing idempotent.
4. **Indicators are computed in Spark (foreachBatch) not in DAX.** EMA/MACD/Wilder-RSI are recursive,
 which DAX handles poorly; DAX is used for KPIs, colors and filters.
5. **Power BI "streaming datasets" are not used** - Microsoft is retiring real-time streaming 
 (push/streaming semantic models). DirectQuery + automatic page refresh is used instead.
6. `prev_close` was added to make schema to calculate the dily change KPI.

## Measurements for the evaluation chapter
```sql
-- end-to-end latency (bar close -> cisible in serving DB), ws mode, 10 s bars
SELECT symbol,
    AVG(EXTRACT(EPOCH FROM ingested_at - ts_utc) - 10) AS avg_latency_s,
    MAX(EXTRACT(EPOCH FROM ingested_at - ts_utc) - 10) AS max_latency_s
FROM stock_bars WHERE source = 'ws' GROUP BY symbol;
```
* Spark throughput: `serving_q.lastProgress` (`processedPowsPerSecond`, `durationMs`).
* Fault tolerance test: stop the Spark job for a few minutes while the producer runs, restart
 it - the checkpint resumes from the stored Kafka offsets and no bars are missing.


Source code at: https://github.com/csbarsony/thesis