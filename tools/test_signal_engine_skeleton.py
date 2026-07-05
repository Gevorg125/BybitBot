from __future__ import annotations

import logging
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from core.signal_engine_skeleton import ReadOnlySignalEngineSkeleton


class FakeMarketBuffers:
    def __init__(self) -> None:
        self.candles = {
            "BTC/USDT:USDT": [
                {
                    "symbol": "BTC/USDT:USDT",
                    "timestamp_ms": 1000 + index * 60_000,
                    "open": 100.0 + index,
                    "high": 101.0 + index,
                    "low": 99.0 + index,
                    "close": 100.0 + index,
                    "volume": 1.0,
                    "confirm": True,
                    "is_final": True,
                }
                for index in range(25)
            ],
            "ETH/USDT:USDT": [
                {
                    "symbol": "ETH/USDT:USDT",
                    "timestamp_ms": 1000 + index * 60_000,
                    "open": 200.0 - index,
                    "high": 201.0 - index,
                    "low": 199.0 - index,
                    "close": 200.0 - index,
                    "volume": 1.0,
                    "confirm": True,
                    "is_final": True,
                }
                for index in range(25)
            ],
        }

    def get_recent_closed_candles(self, symbol: str, limit: int = 20) -> list[dict]:
        return self.candles.get(symbol, [])[-limit:]


def make_ready_readiness_snapshot() -> dict:
    return {
        "global_ready": True,
        "ready_symbols": ["BTC/USDT:USDT", "ETH/USDT:USDT"],
        "blocked_symbols": [],
    }


def make_blocked_readiness_snapshot() -> dict:
    return {
        "global_ready": False,
        "ready_symbols": [],
        "blocked_symbols": ["BTC/USDT:USDT", "ETH/USDT:USDT"],
    }


def make_buffer_snapshots() -> dict:
    return {
        "BTC/USDT:USDT": {
            "count": 120,
            "version": 120,
            "aligned": True,
            "warmed": True,
            "can_trade": True,
            "synthetic_ratio": 0.0,
            "last_ts": 1000,
        },
        "ETH/USDT:USDT": {
            "count": 120,
            "version": 120,
            "aligned": True,
            "warmed": True,
            "can_trade": True,
            "synthetic_ratio": 0.0,
            "last_ts": 1000,
        },
    }


def test_signal_engine_blocks_when_readiness_is_false() -> None:
    engine = ReadOnlySignalEngineSkeleton(
        symbols=["BTC/USDT:USDT", "ETH/USDT:USDT"],
        market_buffers=FakeMarketBuffers(),
        logger=logging.getLogger("test"),
        log_interval_seconds=0.0,
    )

    snapshot = engine.evaluate(
        readiness_snapshot=make_blocked_readiness_snapshot(),
        buffer_snapshots=make_buffer_snapshots(),
        watchdog_snapshot={"global_stale": True},
        position_supervisor_snapshot={"ok": True},
    )

    assert snapshot.global_ready_input is False
    assert snapshot.read_only is True
    assert snapshot.ready_symbols == []
    assert snapshot.blocked_symbols == ["BTC/USDT:USDT", "ETH/USDT:USDT"]

    for decision in snapshot.decisions.values():
        assert decision.decision == "OBSERVE"
        assert decision.ready is False
        assert decision.read_only is True
        assert decision.trade_intent is False
        assert decision.reason == "READINESS_GATE_NOT_READY"


def test_signal_engine_emits_hold_without_trade_intent_when_ready() -> None:
    engine = ReadOnlySignalEngineSkeleton(
        symbols=["BTC/USDT:USDT", "ETH/USDT:USDT"],
        market_buffers=FakeMarketBuffers(),
        logger=logging.getLogger("test"),
        min_candles=20,
        fast_window=5,
        slow_window=20,
        log_interval_seconds=0.0,
    )

    snapshot = engine.evaluate(
        readiness_snapshot=make_ready_readiness_snapshot(),
        buffer_snapshots=make_buffer_snapshots(),
        watchdog_snapshot={"global_stale": False},
        position_supervisor_snapshot={"ok": True},
    )

    assert snapshot.global_ready_input is True
    assert snapshot.read_only is True
    assert snapshot.ready_symbols == ["BTC/USDT:USDT", "ETH/USDT:USDT"]
    assert snapshot.blocked_symbols == []

    btc = snapshot.decisions["BTC/USDT:USDT"]
    eth = snapshot.decisions["ETH/USDT:USDT"]

    assert btc.decision == "HOLD"
    assert btc.reason == "READ_ONLY_SIGNAL_ENGINE_NO_TRADE_INTENT"
    assert btc.ready is True
    assert btc.read_only is True
    assert btc.trade_intent is False
    assert btc.candles_used == 20
    assert btc.trend_bias == "UP"

    assert eth.decision == "HOLD"
    assert eth.reason == "READ_ONLY_SIGNAL_ENGINE_NO_TRADE_INTENT"
    assert eth.ready is True
    assert eth.read_only is True
    assert eth.trade_intent is False
    assert eth.candles_used == 20
    assert eth.trend_bias == "DOWN"


def test_signal_engine_observes_when_candle_export_is_missing() -> None:
    class EmptyMarketBuffers:
        pass

    engine = ReadOnlySignalEngineSkeleton(
        symbols=["BTC/USDT:USDT"],
        market_buffers=EmptyMarketBuffers(),
        logger=logging.getLogger("test"),
        min_candles=20,
        fast_window=5,
        slow_window=20,
        log_interval_seconds=0.0,
    )

    snapshot = engine.evaluate(
        readiness_snapshot={
            "global_ready": True,
            "ready_symbols": ["BTC/USDT:USDT"],
            "blocked_symbols": [],
        },
        buffer_snapshots={
            "BTC/USDT:USDT": {
                "count": 120,
                "version": 120,
                "aligned": True,
                "warmed": True,
                "can_trade": True,
            }
        },
        watchdog_snapshot={"global_stale": False},
        position_supervisor_snapshot={"ok": True},
    )

    decision = snapshot.decisions["BTC/USDT:USDT"]

    assert snapshot.global_ready_input is True
    assert decision.decision == "OBSERVE"
    assert decision.reason == "BUFFER_READY_CANDLE_EXPORT_UNAVAILABLE"
    assert decision.ready is True
    assert decision.read_only is True
    assert decision.trade_intent is False


def test_signal_engine_observes_when_buffer_not_warmed() -> None:
    engine = ReadOnlySignalEngineSkeleton(
        symbols=["BTC/USDT:USDT"],
        market_buffers=FakeMarketBuffers(),
        logger=logging.getLogger("test"),
        log_interval_seconds=0.0,
    )

    snapshot = engine.evaluate(
        readiness_snapshot={
            "global_ready": True,
            "ready_symbols": ["BTC/USDT:USDT"],
            "blocked_symbols": [],
        },
        buffer_snapshots={
            "BTC/USDT:USDT": {
                "count": 5,
                "version": 5,
                "aligned": True,
                "warmed": False,
                "can_trade": False,
            }
        },
        watchdog_snapshot={"global_stale": False},
        position_supervisor_snapshot={"ok": True},
    )

    decision = snapshot.decisions["BTC/USDT:USDT"]

    assert decision.decision == "OBSERVE"
    assert decision.reason == "BUFFER_NOT_WARMED"
    assert decision.ready is False
    assert decision.read_only is True
    assert decision.trade_intent is False


def main() -> None:
    logging.basicConfig(level=logging.WARNING)

    test_signal_engine_blocks_when_readiness_is_false()
    test_signal_engine_emits_hold_without_trade_intent_when_ready()
    test_signal_engine_observes_when_candle_export_is_missing()
    test_signal_engine_observes_when_buffer_not_warmed()

    print("READ-ONLY SIGNAL ENGINE TEST PASSED")


if __name__ == "__main__":
    main()