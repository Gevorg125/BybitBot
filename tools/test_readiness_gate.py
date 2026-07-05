from __future__ import annotations

import logging
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from core.readiness_gate import SignalReadinessGate


def make_fresh_watchdog(symbols: list[str]) -> dict:
    return {
        "total": len(symbols),
        "fresh": len(symbols),
        "stale": 0,
        "never_seen": 0,
        "stale_pct": 0.0,
        "global_stale": False,
        "fresh_symbols": list(symbols),
        "stale_symbols": [],
        "never_seen_symbols": [],
        "per_symbol": {
            symbol: {
                "fresh": True,
            }
            for symbol in symbols
        },
    }


def make_stale_watchdog(symbols: list[str]) -> dict:
    return {
        "total": len(symbols),
        "fresh": 0,
        "stale": len(symbols),
        "never_seen": 0,
        "stale_pct": 1.0,
        "global_stale": True,
        "fresh_symbols": [],
        "stale_symbols": list(symbols),
        "never_seen_symbols": [],
        "per_symbol": {
            symbol: {
                "fresh": False,
            }
            for symbol in symbols
        },
    }


def test_gate_blocks_before_bootstrap() -> None:
    symbol = "BTC/USDT:USDT"

    gate = SignalReadinessGate(
        symbols=[symbol],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=False,
        bootstrap_successful_symbols=[],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={},
        watchdog_snapshot=make_fresh_watchdog([symbol]),
        buffer_snapshots={
            symbol: {
                "count": 120,
                "version": 120,
                "aligned": True,
                "warmed": True,
                "can_trade": True,
                "synthetic_ratio": 0.0,
                "last_ts": 1000,
            }
        },
        position_supervisor_snapshot={"ok": True},
        position_supervisor_ok=True,
        read_only=True,
    )

    assert snapshot.global_ready is False
    assert snapshot.symbols[symbol].ready is False
    assert snapshot.symbols[symbol].read_only is True
    assert "BOOTSTRAP_NOT_DONE" in snapshot.symbols[symbol].reasons
    assert "BOOTSTRAP_SYMBOL_NOT_OK" in snapshot.symbols[symbol].reasons


def test_gate_blocks_when_wss_stale() -> None:
    symbol = "BTC/USDT:USDT"

    gate = SignalReadinessGate(
        symbols=[symbol],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=[symbol],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={symbol: 1000},
        watchdog_snapshot=make_stale_watchdog([symbol]),
        buffer_snapshots={
            symbol: {
                "count": 120,
                "version": 120,
                "aligned": True,
                "warmed": True,
                "can_trade": True,
                "synthetic_ratio": 0.0,
                "last_ts": 1000,
            }
        },
        position_supervisor_snapshot={"ok": True},
        position_supervisor_ok=True,
        read_only=True,
    )

    assert snapshot.global_ready is False
    assert snapshot.symbols[symbol].ready is False
    assert "WSS_NOT_FRESH" in snapshot.symbols[symbol].reasons


def test_gate_blocks_when_buffer_not_warmed() -> None:
    symbol = "BTC/USDT:USDT"

    gate = SignalReadinessGate(
        symbols=[symbol],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=[symbol],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={symbol: 1000},
        watchdog_snapshot=make_fresh_watchdog([symbol]),
        buffer_snapshots={
            symbol: {
                "count": 20,
                "version": 20,
                "aligned": True,
                "warmed": False,
                "can_trade": False,
                "synthetic_ratio": 0.0,
                "last_ts": 1000,
            }
        },
        position_supervisor_snapshot={"ok": True},
        position_supervisor_ok=True,
        read_only=True,
    )

    assert snapshot.global_ready is False
    assert snapshot.symbols[symbol].ready is False
    assert snapshot.symbols[symbol].buffer_can_trade is False
    assert "BUFFER_NOT_WARMED" in snapshot.symbols[symbol].reasons

    # In read-only mode can_trade=False is only a diagnostic/execution-safety flag.
    # It must not block observation by itself.
    assert "BUFFER_CANNOT_TRADE" not in snapshot.symbols[symbol].reasons


def test_gate_blocks_when_buffer_is_behind_watermark() -> None:
    symbol = "BTC/USDT:USDT"

    gate = SignalReadinessGate(
        symbols=[symbol],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=[symbol],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={symbol: 2000},
        watchdog_snapshot=make_fresh_watchdog([symbol]),
        buffer_snapshots={
            symbol: {
                "count": 120,
                "version": 120,
                "aligned": True,
                "warmed": True,
                "can_trade": True,
                "synthetic_ratio": 0.0,
                "last_ts": 1000,
            }
        },
        position_supervisor_snapshot={"ok": True},
        position_supervisor_ok=True,
        read_only=True,
    )

    assert snapshot.global_ready is False
    assert snapshot.symbols[symbol].ready is False
    assert "BUFFER_BEHIND_BOOTSTRAP_WATERMARK" in snapshot.symbols[symbol].reasons


def test_gate_allows_read_only_when_can_trade_false() -> None:
    symbol = "BTC/USDT:USDT"

    gate = SignalReadinessGate(
        symbols=[symbol],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=[symbol],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={symbol: 1000},
        watchdog_snapshot=make_fresh_watchdog([symbol]),
        buffer_snapshots={
            symbol: {
                "count": 120,
                "version": 120,
                "aligned": True,
                "warmed": True,
                "can_trade": False,
                "synthetic_ratio": 0.0,
                "last_ts": 1000,
            }
        },
        position_supervisor_snapshot={"ok": True},
        position_supervisor_ok=True,
        read_only=True,
    )

    assert snapshot.global_ready is True
    assert snapshot.ready_symbols == [symbol]
    assert snapshot.blocked_symbols == []
    assert snapshot.symbols[symbol].ready is True
    assert snapshot.symbols[symbol].read_only is True
    assert snapshot.symbols[symbol].buffer_can_trade is False
    assert snapshot.symbols[symbol].reasons == []


def test_gate_blocks_execution_mode_when_can_trade_false() -> None:
    symbol = "BTC/USDT:USDT"

    gate = SignalReadinessGate(
        symbols=[symbol],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=[symbol],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={symbol: 1000},
        watchdog_snapshot=make_fresh_watchdog([symbol]),
        buffer_snapshots={
            symbol: {
                "count": 120,
                "version": 120,
                "aligned": True,
                "warmed": True,
                "can_trade": False,
                "synthetic_ratio": 0.0,
                "last_ts": 1000,
            }
        },
        position_supervisor_snapshot={"ok": True},
        position_supervisor_ok=True,
        read_only=False,
    )

    assert snapshot.global_ready is False
    assert snapshot.read_only is False
    assert "READ_ONLY_MODE_DISABLED" in snapshot.global_reasons
    assert snapshot.symbols[symbol].ready is False
    assert snapshot.symbols[symbol].buffer_can_trade is False
    assert "BUFFER_CANNOT_TRADE" in snapshot.symbols[symbol].reasons


def test_gate_allows_when_all_conditions_ok() -> None:
    symbols = ["BTC/USDT:USDT", "ETH/USDT:USDT"]

    gate = SignalReadinessGate(
        symbols=symbols,
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=symbols,
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={
            "BTC/USDT:USDT": 1000,
            "ETH/USDT:USDT": 1000,
        },
        watchdog_snapshot=make_fresh_watchdog(symbols),
        buffer_snapshots={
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
        },
        position_supervisor_snapshot={"ok": True},
        position_supervisor_ok=True,
        read_only=True,
    )

    assert snapshot.global_ready is True
    assert snapshot.ready_symbols == symbols
    assert snapshot.blocked_symbols == []
    assert snapshot.symbols["BTC/USDT:USDT"].ready is True
    assert snapshot.symbols["ETH/USDT:USDT"].ready is True


def test_gate_blocks_when_position_supervisor_not_ok() -> None:
    symbol = "BTC/USDT:USDT"

    gate = SignalReadinessGate(
        symbols=[symbol],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=[symbol],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={symbol: 1000},
        watchdog_snapshot=make_fresh_watchdog([symbol]),
        buffer_snapshots={
            symbol: {
                "count": 120,
                "version": 120,
                "aligned": True,
                "warmed": True,
                "can_trade": True,
                "synthetic_ratio": 0.0,
                "last_ts": 1000,
            }
        },
        position_supervisor_snapshot={
            "ok": False,
            "error": "simulated supervisor failure",
        },
        position_supervisor_ok=False,
        read_only=True,
    )

    assert snapshot.global_ready is False
    assert snapshot.symbols[symbol].ready is False
    assert "POSITION_SUPERVISOR_NOT_OK" in snapshot.symbols[symbol].reasons


def main() -> None:
    logging.basicConfig(level=logging.WARNING)

    test_gate_blocks_before_bootstrap()
    test_gate_blocks_when_wss_stale()
    test_gate_blocks_when_buffer_not_warmed()
    test_gate_blocks_when_buffer_is_behind_watermark()
    test_gate_allows_read_only_when_can_trade_false()
    test_gate_blocks_execution_mode_when_can_trade_false()
    test_gate_allows_when_all_conditions_ok()
    test_gate_blocks_when_position_supervisor_not_ok()

    print("SIGNAL READINESS GATE TEST PASSED")


if __name__ == "__main__":
    main()