from producer.bar_aggregator import BarAggregator

T0 = 1_778_337_000 # aligned to 10 s


def test_ohlc_and_close_on_next_window():
    agg = BarAggregator(bar_seconds=10)
    assert agg.add_tick("AAPL", T0 + 0.5, 100.0, 1_000) == []
    assert agg.add_tick("AAPL", T0 + 3, 101.5, 1_200) == []
    assert agg.add_tick("AAPL", T0 + 7, 99.5, 1_300) == []
    assert agg.add_tick("AAPL", T0 + 9.9, 100.7, 1_450) == []
    closed = agg.add_tick("AAPL", T0 + 10.1, 100.9, 1_500)
    assert len(closed) == 1
    bar = closed[0]
    assert (bar["open"], bar["high"], bar["low"], bar["close"]) == (100.0, 101.5, 99.5, 100.7)
    assert bar["volume"] == 450
    assert bar["timestamp"].endswith("Z")


def test_volume_uses_previous_bar_as_base():
    agg = BarAggregator(bar_seconds=10)
    agg.add_tick("AAPL", T0 + 1, 100, 1_000)
    agg.add_tick("AAPL", T0 + 5, 100, 1_100)
    agg.add_tick("AAPL", T0 + 11, 100, 1_180)       # closes bar 1 (vol 100)
    closed = agg.add_tick("AAPL", T0 + 21, 100, 1_250)  # closes bar 2
    assert closed[0]["volume"] == 80                # 1180 - 1100, not 0


def test_symbols_are_independent_and_flush():
    agg = BarAggregator(bar_seconds=10)
    agg.add_tick("AAPL", T0 + 1, 100, 10)
    agg.add_tick("NVDA", T0 + 2, 200, 20)
    assert agg.flush(T0 + 5) == []
    out = agg.flush(T0 + 10)
    assert sorted(b["symbol"] for b in out) == ["AAPL", "NVDA"]


def test_late_tick_is_ignored():
    agg = BarAggregator(bar_seconds=10)
    agg.add_tick("AAPL", T0 + 12, 100, 10)
    assert agg.add_tick("AAPL", T0 + 3, 50, 5) == []
    bar = agg.flush(T0 + 30)[0]
    assert bar["low"] == 100


def test_missing_volume_gives_zero():
    agg = BarAggregator(bar_seconds=10)
    agg.add_tick("BTC-USD", T0 + 1, 60_000.0)
    bar = agg.flush(T0 + 10)[0]
    assert bar["volume"] == 0