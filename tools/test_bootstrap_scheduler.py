from __future__ import annotations

import sys
import time
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from core.bootstrap_scheduler import BootstrapScheduler
from core.market_buffers import DEFAULT_INTERVAL_MS, MarketBufferStore


SYMBOLS = [
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
]


class FakeExchange:
    def fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str = "1m",
        limit: int = 130,
    ):
        current_minute = (
            int(time.time() * 1000)
            // DEFAULT_INTERVAL_MS
            * DEFAULT_INTERVAL_MS
        )

        first_timestamp = current_minute - limit * DEFAULT_INTERVAL_MS

        rows = []

        base_price = 60000.0 if symbol.startswith("BTC") else 1800.0

        for index in range(limit):
            timestamp = first_timestamp + index * DEFAULT_INTERVAL_MS
            price = base_price + index

            rows.append([
                timestamp,
                price,
                price + 5,
                price - 5,
                price + 1,
                100.0 + index,
            ])

        return rows


def main():
    store = MarketBufferStore(
        symbols=SYMBOLS,
        buffer_size=300,
        interval_ms=DEFAULT_INTERVAL_MS,
        indicator_min_ready_candles=120,
        max_market_data_stale_seconds=60,
    )

    scheduler = BootstrapScheduler(
        exchange=FakeExchange(),
        market_buffer_store=store,
        symbols=SYMBOLS,
        timeframe="1m",
        min_history_candles=120,
        fetch_extra_candles=10,
        max_retries=1,
        batch_size=5,
        batch_pause_seconds=0,
        symbol_pause_seconds=0,
        rate_limit_sleep_seconds=0,
    )

    results = scheduler.run()
    watermarks = scheduler.get_successful_watermarks(results)

    print("RESULTS:")
    for symbol, result in results.items():
        print(symbol, result)

    print("WATERMARKS:", watermarks)

    for symbol in SYMBOLS:
        result = results[symbol]
        snapshot = store.get_snapshot(symbol)

        print("\nSNAPSHOT:", symbol)
        print("count:", snapshot.closed_candles_count)
        print("aligned:", snapshot.is_time_aligned)
        print("warmed:", snapshot.is_warmed_up)
        print("can_trade:", snapshot.can_trade)
        print("last_ts:", int(snapshot.timestamp_array[-1]))
        print("synthetic_ratio:", snapshot.synthetic_ratio_lookback)

        assert result.success is True
        assert snapshot.closed_candles_count == 120
        assert snapshot.is_time_aligned is True
        assert snapshot.is_warmed_up is True
        assert snapshot.can_trade is True
        assert snapshot.synthetic_ratio_lookback == 0.0
        assert symbol in watermarks
        assert watermarks[symbol] == int(snapshot.timestamp_array[-1])

    print("\nBOOTSTRAP SCHEDULER TEST PASSED")


if __name__ == "__main__":
    main()