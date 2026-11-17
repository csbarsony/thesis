import numpy as np
import pandas as pd
import pytest

from common.indicators import compute_all, ema, macd, rsi, sma


def test_sma_matches_manual_mean():
    s = pd.Series(np.arange(1, 31, dtype=float))
    out = sma(s, 20)
    assert out.iloc[:19].isna().all()
    assert out.iloc[19] == pytest.approx(np.mean(np.arange(1, 21)))
    assert out.iloc[-1] == pytest.approx(np.mean(np.arange(11, 31)))


    def test_rsi_only_gains_is_100_only_losses_is_0_flat_is_50():
        up = pd.Series(np.arange(1, 41, dtype=float))
        down = up[::-1].reset_index(drop=True)
        flat = pd.Series([10.0] * 40)
        assert rsi(up, 14).iloc[-1] == pytest.approx(100.0)
        assert rsi(down, 14).iloc[-1] == pytest.approx(0.0)
        assert rsi(flat, 14).iloc[-1] == pytest.approx(50.0)


def test_rsi_bounded():
    rng = np.random.default_rng(42)
    s = pd.Series(100 + rng.normal(0, 1, 500).cumsum())
    r = rsi(s, 14).dropna()
    assert ((r >= 0) & (r <= 100)).all()


def test_ema_first_value_and_recursion():
    s = pd.Series([1.0, 2.0, 3.0, 4.0])
    e = ema(s, 3)
    assert e.iloc[2] == pytest.approx(2.25)
    assert e.iloc[3] == pytest.approx(0.5 * 4 + 0.5 * 2.25)


def test_macd_constant_price_is_zero():
    m = macd(pd.Series([50.0] * 100))
    assert m.dropna().abs().max().max() == pytest.approx(0.0)


def test_macd_hist_is_line_minus_signal():
    rng = np.random.default_rng(1)
    m = macd(pd.Series(100 + rng.normal(0, 1, 200).cumsum())).dropna()
    assert np.allclose(m["macd_hist"], m["macd"] - m["macd_signal"])


def test_compute_all_sorts_and_keeps_keys():
    ts = pd.date_range("2026-05-09 14:30", periods=60, freq="10s")
    df = pd.DataFrame({"symbol": "AAPL", "ts_utc": ts, "close": np.linspace(100, 110, 60)})
    out = compute_all(df.sample(frac=1, random_state=0))
    assert list(out["ts_utc"]) == list(ts)
    assert set(out.columns) == {"symbol", "ts_utc", "sma20", "rsi14", "macd", "macd_signal", "macd_hist"}
    assert out["rsi14"].iloc[-1] == pytest.approx(100.0)