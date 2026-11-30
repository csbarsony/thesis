"""Yahoo Finance -> Kafka producer

Two source modes:
    poll:   every POLL_INTERVAL_SEC calls history(interval="1m"). Yahoo's finest bar size
            is 1 minute, so the current minute bar si re-sent (and updated) every 10 s;
            Spark upserts by (symbol, timestamp).
    ws:     subscribes to Yahoo's live Websocket and builds true 10-second OHLCV
            bars from the ticks (BarAggregator).

Message key = symbol (same symbol -> same partition -> ordering preserved).
Message value = JSON, eg.
    {"symbol":"AAPL","timestamp":"2026-05-09T14:30:10Z","open":"185.2","high":185.45,
    "low":185.15,"close":185.3,"volume":12500,"prev_close":184.1,"source":"ws"}

Run: python -m producer.stock_producer --mode ws
"""
from __future__ import annotations

import argparse
import json
import logging
import threading
import time
from datetime import timezone
from typing import Dict, Optional

import yfinance as yf
import confluent_kafka
import pandas as pd
from confluent_kafka import Producer

from common import config
from producer.bar_aggregator import BarAggregator

log = logging.getLogger("producer")
_stop = threading.Event()


# -- Kafka
def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "client.id": "yfinance-producer",
        "acks": "all",              # wait for the broker to presist the message
        "enable.idempotence": True,  # no duplicates on retry
        "linger.ms" : 50,
        "compression.type": "lz4",
    })


def _delivery(err, msg):
    if err is not None:
        log.error("Delivery failed for %s: %s", msg.key(), err)


def send(producer: Producer, record: dict)-> None:
    producer.produce(config.KAFKA_TOPIC, key=record["symbol"].encode(),
                     value=json.dumps(record).encode("utf-8"), on_delivery=_delivery)
    producer.poll(0)
    log.info("-> %s %s close=%.4f vol=%s", record["symbol"], record["timestamp"],
             record["close"], record["volume"])


# -- helpers
def previous_close(symbol: str) -> Optional[float]:
    tk = yf.Ticker(symbol)
    try:
        v = tk.fast_info['previousClose']
        if v:
            return float(v)
    except Exception as exc:
        log.warning("fast_info previousClose failed for %s: %s", symbol, exc)
    try:
        d = tk.history(period="5d", interval="1d")
        today = pd.TimeStamp.now(tz=d.index.tz).normalize()
        d = d[d.index < today]
        if not d.empty:
            return float(d["Close"].iloc[-1])
    except Exception as exc:
        log.warning("history() previous close failed for %s: %s", symbol, exc)
    return None


def _num(msg: dict, *keys, cast=float):
    for k in keys:
        if k in msg and msg[k] not in (None, ""):
            try:
                return cast(msg[k])
            except (TypeError, ValueError):
                pass
    return None


# -- poll mode
def run_poll(producer: Producer, symbols) -> None:
    prev_close: Dict[str, Optional[float]] = {s: previous_close(s) for s in symbols}
    tickers = {s: yf.Ticker(s) for s in symbols}
    while not _stop.is_set():
        started = time.time()
        for sym, tk in tickers.items():
            try:
                df = tk.history(period="1d", interval="1m", prepost=False, auto_adjust=False)
            except Exception as exc:    # noqa: BLE001
                log.warning("history() failed for %s: %s", sym, exc)
                continue
            if df.empty:
                continue
            # last 2 rows: finalises the previous minute + current (still forming) minutes
            for ts, row in df.tail(2).iterrows():
                send(producer, {
                    "symbol": sym,
                    "timestamp": ts.tz_convert(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "open": float(row["Open"]), 
                    "high": float(row["High"]),
                    "low": float(row["Low"]),
                    "close": float(row["Close"]),
                    "volume": int(row["Volume"]),
                    "prev_close": prev_close.get(sym),
                    "source": "poll",
                })
        producer.flush(5)
        _stop.wait(max(0.0, config.POLL_INTERVAL_SEC - (time.time() - started)))


# -- ws mode
def run_ws(producer: Producer, symbols) -> None:
    agg = BarAggregator(bar_seconds=config.BAR_SECONDS)
    lock = threading.Lock()
    prev_close = {s: previous_close(s) for s in symbols}
    log.info("Previous closes: %s", prev_close)

    def on_message(msg: dict) -> None:
        sym = msg.get("id")
        price = _num(msg, "price")
        if not sym or price is None:
            return
        t = _num(msg, "time", cast=int)             # epoch milliseconds
        epoch_s = t / 1000.0 if t else time.time()
        day_vol = _num(msg, "day_volume", "dayVolume", cast=int)
        pc = _num(msg, "previous_close", "previousClose") or prev_close.get(sym)
        with lock:
            for bar in agg.add_tick(sym, epoch_s, price, day_vol, pc):
                send(producer, bar)

    def flusher() -> None:      # emits bars even if the next tick is late / market is quiet
        while not _stop.is_set():
            _stop.wait(1.0)
            with lock:
                for bar in agg.flush(time.time() - 2):
                    send(producer, bar)

    threading.Thread(target=flusher, daemon=True).start()
    while not _stop.is_set():
        try:
            ws = yf.WebSocket(verbose=False)
            ws.subscribe(symbols)
            ws.listen(on_message)
        except Exception as exc: 
            log.warning("WebSocket dropped (%s) - reconnecting in 5 s", exc)
            _stop.wait(5)


# -- main
def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["poll", "ws"], default="ws")
    ap.add_argument("--symbols", default=",".join(config.SYMBOLS))
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    producer = make_producer()
    log.info("Streaming %s to topic '%s' (%s mode)", symbols, config.KAFKA_TOPIC, args.mode)
    try:
        (run_ws if args.mode == "ws" else run_poll)(producer, symbols)
    except KeyboardInterrupt:
        log.info("Stopping...")
        _stop.set()
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()