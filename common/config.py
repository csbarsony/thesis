"""Central configuration, read from environment / .env."""
import os
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
except ImportError:     # dotenv is optional
    pass

def _get(name: str, default: str) -> str:
    """Get a configuration value from the environment, or use a default."""
    return os.environ.get(name, default)


KAFKA_BOOTSTRAP = _get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = _get("KAFKA_TOPIC", "stock-prices")
SYMBOLS = [s.strip().upper() for s in _get("SYMBOLS", "AAPL,NVDA,MSFT,BTC-USD").split(",") if s.strip()]
POLL_INTERVAL_SEC = float(_get("POLL_INTERVAL_SEC", "10"))
BAR_SECONDS = int(_get("BAR_SECONDS", "10"))

PG = {
    "host": _get("PG_HOST", "localhost"),
    "port": int(_get("PG_PORT", "5432")),
    "dbname": _get("PG_DBNAME", "stocks"),
    "user": _get("PG_USER", "stocks"),
    "password": _get("PG_PASSWORD", "stocks"),
}

DATA_DIR = Path(_get("DATA_DIR", Path(__file__).resolve().parents[1] / "data")).resolve()
BRONZE_PATH = DATA_DIR / "lake" / "stock_bars"      # Parquet = Spark SQL long-term table
CHECKPOINT_DIR = DATA_DIR / "checkpoints"

# Indicator parameters
SMA_PERIOD = 20
RSI_PERIOD = 14
MACD_FAST, MACD_SLOW, MACD_SIGNAL = 12, 26, 9
INDICATOR_LOOKBACK = 300    # bars re-read per symbol when recomputing indicators