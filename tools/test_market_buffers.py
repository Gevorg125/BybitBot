from __future__ import annotations

import sys
import time
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from core.market_buffers import DEFAULT_INTERVAL_MS, MarketBufferStore, MarketCandle


SYMBOL = "BTC/USDT:USDT"


def aligned_minute_ms() -> int:
    return int(time.time() * 1000) // DEFAULT_INTERVAL_MS * DEFAULT_INTERVAL_MS


def make_real_candle(
    timestamp_ms: int,
    price: float,
    received_at_ms: int | None = None,
) -> MarketCandle:
    return MarketCandle(
        symbol=SYMBOL,
        timestamp_ms=timestamp_ms,
        open=price,
        high=price + 1,
        low=price - 1,
        close=price,
        volume=10.0,
        is_synthetic=False,
        is_final=True,
        received_at_ms=received_at_ms or int(time.time() * 1000),
        source="TEST_REAL",
    )


def make_live_candle(
    timestamp_ms: int,
    price: float,
) -> MarketCandle:
    return MarketCandle(
        symbol=SYMBOL,
        timestamp_ms=timestamp_ms,
        open=price,
        high=price + 1,
        low=price - 1,
        close=price,
        volume=10.0,
        is_synthetic=False,
        is_final=False,
        received_at_ms=int(time.time() * 1000),
        source="TEST_LIVE",
    )


def print_result(name: str, value):
    print(f"{name}: {value}")


def main():
    store = MarketBufferStore(
        symbols=[SYMBOL],
        buffer_size=10,
        indicator_min_ready_candles=3,
        synthetic_ratio_lookback=10,
        max_synthetic_candle_ratio=0.50,
        synthetic_overwrite_window_seconds=5,
        max_market_data_stale_seconds=60,
    )

    t0 = aligned_minute_ms() - 5 * DEFAULT_INTERVAL_MS
    t1 = t0 + DEFAULT_INTERVAL_MS
    t2 = t1 + DEFAULT_INTERVAL_MS
    t3 = t2 + DEFAULT_INTERVAL_MS
    t4 = t3 + DEFAULT_INTERVAL_MS

    r1 = store.append_real_candle(SYMBOL, make_real_candle(t0, 100.0))
    r2 = store.append_real_candle(SYMBOL, make_real_candle(t1, 101.0))

    print_result("append t0", r1)
    print_result("append t1", r2)

    live = store.append_or_update_candle(SYMBOL, make_live_candle(t2, 102.0))
    print_result("live candle", live)

    before_gap = store.describe_symbol(SYMBOL)
    print_result("before gap", before_gap)

    gap_result = store.append_real_candle(SYMBOL, make_real_candle(t3, 103.0))
    print_result("gap result", gap_result)

    after_gap = store.describe_symbol(SYMBOL)
    print_result("after gap", after_gap)

    delayed_real_t2 = make_real_candle(
        timestamp_ms=t2,
        price=102.0,
        received_at_ms=t2 + DEFAULT_INTERVAL_MS + 1_000,
    )

    overwrite = store.append_real_candle(SYMBOL, delayed_real_t2)
    print_result("overwrite synthetic t2", overwrite)

    store.append_real_candle(SYMBOL, make_real_candle(t4, 104.0))

    store.update_ticker(
        SYMBOL,
        bid=104.0,
        ask=104.1,
        last=104.05,
    )

    snapshot = store.get_snapshot(SYMBOL)

    print("\nSNAPSHOT")
    print("symbol:", snapshot.symbol)
    print("closed_candles_count:", snapshot.closed_candles_count)
    print("timestamps:", snapshot.timestamp_array.tolist())
    print("close:", snapshot.close_array.tolist())
    print("synthetic:", snapshot.is_synthetic_array.tolist())
    print("final:", snapshot.is_final_array.tolist())
    print("is_time_aligned:", snapshot.is_time_aligned)
    print("is_warmed_up:", snapshot.is_warmed_up)
    print("can_trade:", snapshot.can_trade)
    print("synthetic_ratio:", snapshot.synthetic_ratio_lookback)
    print("last_candle_is_synthetic:", snapshot.last_candle_is_synthetic)
    print("last_candle_is_final:", snapshot.last_candle_is_final)

    assert snapshot.closed_candles_count == 5
    assert snapshot.is_time_aligned is True
    assert snapshot.last_candle_is_synthetic is False
    assert snapshot.last_candle_is_final is True
    assert snapshot.is_warmed_up is True
    assert snapshot.can_trade is True

    synthetic_count = sum(snapshot.is_synthetic_array.tolist())
    assert synthetic_count == 0

    print("\nMARKET BUFFER TEST PASSED")


if __name__ == "__main__":
    main()