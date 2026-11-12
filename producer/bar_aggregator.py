"""Builds fixed-lenght OHLCV bars (default 10 s) from individual price ticks.

Yahoo's WebSocket sends ticks with a *cumulative* day volume, so bar volume is
the difference of the day_volume between consecutive bars.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional

@dataclass
class _OpenBar:
    start: int
    open: float
    high: float
    low: float
    close: float
    first_day_vol: Optional[int]
    last_day_vol: Optional[int]
    prev_close: Optional[float] = None


@dataclass
class BarAggregator:
    bar_seconds: int = 10
    _bars: Dict[str, _OpenBar] = field(default_factory=dict)
    _last_closed_day_vol: Dict[str, int] = field(default_factory=dict)

    def _align(self, epoch_s: float) -> int:
        return int(epoch_s // self.bar_seconds * self.bar_seconds)

    def add_tick(self, symbol: str, epoch_s: float, price: float,
                 day_volume: Optional[int] = None, prev_close: Optional[float] = None) -> List[dict]:
        """Add one tick. Returns the list of bars that were closed by this tick (0 or 1)"""
        start = self._align(epoch_s)
        closed: List[dict] = []
        bar = self._bars.get(symbol)

        if bar is not None and start < bar.start:
            return closed

        if bar is not None and start > bar.start:
            closed.append(self._finalize(symbol, bar))
            bar = None

        if bar is None:
            self._bars[symbol] = _OpenBar(
                start=start, 
                open=price, 
                high=price, 
                low=price, 
                close=price, 
                first_day_vol=day_volume, 
                last_day_vol=day_volume, 
                prev_close=prev_close
            )
        else:
            bar.high = max(bar.high, price)
            bar.low = min(bar.low, price)
            bar.close = price
            if day_volume is not None: 
                bar.last_day_vol = day_volume
                if bar.first_day_vol is None:
                    bar.first_day_vol = day_volume
            if prev_close is not None:
                bar.prev_close = prev_close
        return closed

    def flush(self, now_epoch_s: float) -> List[dict]:
        """Close bars whose time window has fully elapsed (call periodically)."""
        out = []
        for sym, bar in list(self._bars.items()):
            if now_epoch_s >= bar.start + self.bar_seconds:
                out.append(self._finalize(sym, bar))
                del self._bars[sym]
        return out

    def _finalize(self, symbol: str, bar: _OpenBar) -> dict:
        base = self._last_closed_day_vol.get(symbol, bar.first_day_vol)
        volume = 0
        if bar.last_day_vol is not None and base is not None:
            volume = max(0, bar.last_day_vol - base)    # day volume resets at session start
            self._last_closed_day_vol[symbol] = bar.last_day_vol
        return {
            "symbol": symbol,
            "timestamp": datetime.fromtimestamp(bar.start, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "open": round(bar.open, 6),
            "high": round(bar.high, 6),
            "low": round(bar.low, 6),
            "close": round(bar.close, 6),
            "volume": int(volume),
            "prev_close": bar.prev_close,
            "source": "ws"
        }