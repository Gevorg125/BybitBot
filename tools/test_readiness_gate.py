from __future__ import annotations

import logging
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from core.readiness_gate import SignalReadinessGate


def test_gate_blocks_before_bootstrap() -> None:
    gate = SignalReadinessGate(
        symbols=["BTC/USDT:USDT"],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=False,
        bootstrap_successful_symbols=[],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={},
        watchdog_snapshot={
            "total": 1,
            "fresh": 1,
            "stale": 0,
            "never_seen": 0,
            "stale_pct": 0.0,
            "global_stale": False,
            "fresh_symbols": ["BTC/USDT:USDT"],
            "stale_symbols": [],
            "never_seen_symbols": [],
            "per_symbol": {
                "BTC/USDT:USDT": {
                    "fresh": True,
                }
            },
        },
        buffer_snapshots={
            "BTC/USDT:USDT": {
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
    assert snapshot.symbols["BTC/USDT:USDT"].ready is False
    assert "BOOTSTRAP_NOT_DONE" in snapshot.symbols["BTC/USDT:USDT"].reasons


def test_gate_blocks_when_wss_stale() -> None:
    gate = SignalReadinessGate(
        symbols=["BTC/USDT:USDT"],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=["BTC/USDT:USDT"],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={"BTC/USDT:USDT": 1000},
        watchdog_snapshot={
            "total": 1,
            "fresh": 0,
            "stale": 1,
            "never_seen": 0,
            "stale_pct": 1.0,
            "global_stale": True,
            "fresh_symbols": [],
            "stale_symbols": ["BTC/USDT:USDT"],
            "never_seen_symbols": [],
            "per_symbol": {
                "BTC/USDT:USDT": {
                    "fresh": False,
                }
            },
        },
        buffer_snapshots={
            "BTC/USDT:USDT": {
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
    assert snapshot.symbols["BTC/USDT:USDT"].ready is False
    assert "WSS_NOT_FRESH" in snapshot.symbols["BTC/USDT:USDT"].reasons


def test_gate_blocks_when_buffer_not_warmed() -> None:
    gate = SignalReadinessGate(
        symbols=["BTC/USDT:USDT"],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=["BTC/USDT:USDT"],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={"BTC/USDT:USDT": 1000},
        watchdog_snapshot={
            "total": 1,
            "fresh": 1,
            "stale": 0,
            "never_seen": 0,
            "stale_pct": 0.0,
            "global_stale": False,
            "fresh_symbols": ["BTC/USDT:USDT"],
            "stale_symbols": [],
            "never_seen_symbols": [],
            "per_symbol": {
                "BTC/USDT:USDT": {
                    "fresh": True,
                }
            },
        },
        buffer_snapshots={
            "BTC/USDT:USDT": {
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
    assert snapshot.symbols["BTC/USDT:USDT"].ready is False
    assert "BUFFER_NOT_WARMED" in snapshot.symbols["BTC/USDT:USDT"].reasons
    assert "BUFFER_CANNOT_TRADE" in snapshot.symbols["BTC/USDT:USDT"].reasons


def test_gate_blocks_when_buffer_is_behind_watermark() -> None:
    gate = SignalReadinessGate(
        symbols=["BTC/USDT:USDT"],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=["BTC/USDT:USDT"],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={"BTC/USDT:USDT": 2000},
        watchdog_snapshot={
            "total": 1,
            "fresh": 1,
            "stale": 0,
            "never_seen": 0,
            "stale_pct": 0.0,
            "global_stale": False,
            "fresh_symbols": ["BTC/USDT:USDT"],
            "stale_symbols": [],
            "never_seen_symbols": [],
            "per_symbol": {
                "BTC/USDT:USDT": {
                    "fresh": True,
                }
            },
        },
        buffer_snapshots={
            "BTC/USDT:USDT": {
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
    assert snapshot.symbols["BTC/USDT:USDT"].ready is False
    assert "BUFFER_BEHIND_BOOTSTRAP_WATERMARK" in snapshot.symbols["BTC/USDT:USDT"].reasons


def test_gate_allows_when_all_conditions_ok() -> None:
    gate = SignalReadinessGate(
        symbols=["BTC/USDT:USDT", "ETH/USDT:USDT"],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=["BTC/USDT:USDT", "ETH/USDT:USDT"],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={
            "BTC/USDT:USDT": 1000,
            "ETH/USDT:USDT": 1000,
        },
        watchdog_snapshot={
            "total": 2,
            "fresh": 2,
            "stale": 0,
            "never_seen": 0,
            "stale_pct": 0.0,
            "global_stale": False,
            "fresh_symbols": ["BTC/USDT:USDT", "ETH/USDT:USDT"],
            "stale_symbols": [],
            "never_seen_symbols": [],
            "per_symbol": {
                "BTC/USDT:USDT": {
                    "fresh": True,
                },
                "ETH/USDT:USDT": {
                    "fresh": True,
                },
            },
        },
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
    assert snapshot.ready_symbols == ["BTC/USDT:USDT", "ETH/USDT:USDT"]
    assert snapshot.blocked_symbols == []
    assert snapshot.symbols["BTC/USDT:USDT"].ready is True
    assert snapshot.symbols["ETH/USDT:USDT"].ready is True


def test_gate_blocks_when_position_supervisor_not_ok() -> None:
    gate = SignalReadinessGate(
        symbols=["BTC/USDT:USDT"],
        logger=logging.getLogger("test"),
        log_every_evaluation=False,
    )

    snapshot = gate.evaluate(
        bootstrap_done=True,
        bootstrap_successful_symbols=["BTC/USDT:USDT"],
        bootstrap_failed_symbols=[],
        bootstrap_watermarks={"BTC/USDT:USDT": 1000},
        watchdog_snapshot={
            "total": 1,
            "fresh": 1,
            "stale": 0,
            "never_seen": 0,
            "stale_pct": 0.0,
            "global_stale": False,
            "fresh_symbols": ["BTC/USDT:USDT"],
            "stale_symbols": [],
            "never_seen_symbols": [],
            "per_symbol": {
                "BTC/USDT:USDT": {
                    "fresh": True,
                }
            },
        },
        buffer_snapshots={
            "BTC/USDT:USDT": {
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
    assert snapshot.symbols["BTC/USDT:USDT"].ready is False
    assert "POSITION_SUPERVISOR_NOT_OK" in snapshot.symbols["BTC/USDT:USDT"].reasons


def main() -> None:
    logging.basicConfig(level=logging.WARNING)

    test_gate_blocks_before_bootstrap()
    test_gate_blocks_when_wss_stale()
    test_gate_blocks_when_buffer_not_warmed()
    test_gate_blocks_when_buffer_is_behind_watermark()
    test_gate_allows_when_all_conditions_ok()
    test_gate_blocks_when_position_supervisor_not_ok()

    print("SIGNAL READINESS GATE TEST PASSED")


if __name__ == "__main__":
    main()