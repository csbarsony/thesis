"""Technical indicators used on the dashboard.

All functions take a pandas Series of close prices ordered by time.
EMA-based indicators are recursive, whick is awkward in DAX,
so they are computed in the processing layer and stored next to the bars.
"""
from __future__ import annotations

import numpy as np
import pandas as pd


def sma(close: pd.Series, period: int = 20) -> pd.Series:
    """Simple moving average. NaN until `period` observations are available."""
    return close.rolling(window=period, min_periods=period).mean()


def ema(close: pd.Series, period: int) -> pd.Series:
    """Exponential moving average, alpha = 2 / (period + 1)."""
    return close.ewm(span=period, adjust=False, min_periods=period).mean()


def rsi(close: pd.Series, period: int = 14) -> pd.Series:
    """
    Wilder's Relative Strength Index.
    RS = avg gain / avg loss, RSI = 100 - (100 / (1 + RS))
    """
    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)
    avg_gain = gain.ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()
    avg_loss = loss.ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()
    rs = avg_gain / avg_loss
    out = 100.0 - (100.0 / (1.0 + rs))
    # avg_loss == 0 -> only gains -> RSI 100; both 0 -> flat -> 50
    out = out.where(avg_loss != 0, 100.0)
    out = out.where(~((avg_gain == 0) & (avg_loss == 0)), 50.0)
    return out.where(avg_gain.notna())


def macd(close: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9) -> pd.DataFrame:
    """
    Moving Average Convergence Divergence.
    MACD line = EMA(fast) - EMA(slow); signal = EMA(signal) of MACD line; hist = MACD - signal.
    """
    line = ema(close, fast) - ema(close, slow)
    sig = line.ewm(span=signal, adjust=False, min_periods=signal).mean()
    return pd.DataFrame({"macd": line, "macd_signal": sig, "macd_hist": line - sig})


def compute_all(bars: pd.DataFrame, sma_period=20, rsi_period=14, fast=12, slow=26, signal=9) -> pd.DataFrame:
    """bars: columns [symbol, ts_utc, close] for ONE symbol. Returns indicator frame."""
    bars = bars.sort_values("ts_utc").reset_index(drop=True)
    close = bars["close"].astype(float)
    out = pd.DataFrame({
        "symbol": bars["symbol"],
        "ts_utc": bars["ts_utc"],
        "sma20": sma(close, sma_period),
        "rsi14": rsi(close, rsi_period),
    })
    out = pd.concat([out, macd(close, fast, slow, signal)], axis=1)
    return out.replace([np.inf, -np.inf], np.nan)

