from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _get_value(obj: Any, key: str, default: Any = None) -> Any:
    if obj is None:
        return default

    if isinstance(obj, dict):
        return obj.get(key, default)

    return getattr(obj, key, default)


def _get_first_value(obj: Any, keys: list[str], default: Any = None) -> Any:
    for key in keys:
        value = _get_value(obj, key, None)
        if value is not None:
            return value

    return default


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value

    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y", "ok"}

    return bool(value)


def _as_int_or_none(value: Any) -> int | None:
    if value is None:
        return None

    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class SymbolReadiness:
    symbol: str
    ready: bool
    bootstrap_done: bool
    bootstrap_ok: bool
    wss_fresh: bool
    buffer_present: bool
    buffer_warmed: bool
    buffer_can_trade: bool
    buffer_aligned: bool
    position_supervisor_ok: bool
    read_only: bool
    watermark_ts: int | None
    buffer_last_ts: int | None
    reasons: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "ready": self.ready,
            "bootstrap_done": self.bootstrap_done,
            "bootstrap_ok": self.bootstrap_ok,
            "wss_fresh": self.wss_fresh,
            "buffer_present": self.buffer_present,
            "buffer_warmed": self.buffer_warmed,
            "buffer_can_trade": self.buffer_can_trade,
            "buffer_aligned": self.buffer_aligned,
            "position_supervisor_ok": self.position_supervisor_ok,
            "read_only": self.read_only,
            "watermark_ts": self.watermark_ts,
            "buffer_last_ts": self.buffer_last_ts,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class ReadinessSnapshot:
    timestamp_utc: str
    global_ready: bool
    read_only: bool
    bootstrap_done: bool
    ready_symbols: list[str]
    blocked_symbols: list[str]
    symbols: dict[str, SymbolReadiness]
    global_reasons: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp_utc": self.timestamp_utc,
            "global_ready": self.global_ready,
            "read_only": self.read_only,
            "bootstrap_done": self.bootstrap_done,
            "ready_symbols": list(self.ready_symbols),
            "blocked_symbols": list(self.blocked_symbols),
            "global_reasons": list(self.global_reasons),
            "symbols": {
                symbol: readiness.to_dict()
                for symbol, readiness in self.symbols.items()
            },
        }


class SignalReadinessGate:
    """
    Readiness gate for V6.

    In READ-ONLY mode this gate allows downstream diagnostic signal code
    to read market buffers when data is bootstrapped, WSS is fresh,
    buffers are warmed/aligned, and supervisor is OK.

    Important distinction:
    - buffer_can_trade=False blocks execution/trading mode.
    - buffer_can_trade=False does NOT block read-only signal observation.

    This component NEVER sends orders, NEVER closes positions,
    and NEVER changes TP/SL.
    """

    def __init__(
        self,
        *,
        symbols: list[str],
        logger: logging.Logger | None = None,
        log_every_evaluation: bool = True,
    ) -> None:
        if not symbols:
            raise ValueError("SignalReadinessGate requires at least one symbol")

        self.symbols = list(symbols)
        self.logger = logger or logging.getLogger(__name__)
        self.log_every_evaluation = log_every_evaluation

        self._last_snapshot: ReadinessSnapshot | None = None
        self._last_symbol_states: dict[str, bool] = {}

    @property
    def last_snapshot(self) -> ReadinessSnapshot | None:
        return self._last_snapshot

    def evaluate(
        self,
        *,
        bootstrap_done: bool,
        bootstrap_successful_symbols: list[str] | set[str] | tuple[str, ...] | None,
        bootstrap_failed_symbols: list[str] | set[str] | tuple[str, ...] | None,
        bootstrap_watermarks: dict[str, int] | None,
        watchdog_snapshot: Any,
        buffer_snapshots: dict[str, Any],
        position_supervisor_snapshot: Any | None = None,
        position_supervisor_ok: bool = True,
        read_only: bool = True,
    ) -> ReadinessSnapshot:
        successful = set(bootstrap_successful_symbols or [])
        failed = set(bootstrap_failed_symbols or [])
        watermarks = dict(bootstrap_watermarks or {})

        symbol_results: dict[str, SymbolReadiness] = {}
        ready_symbols: list[str] = []
        blocked_symbols: list[str] = []

        global_reasons: list[str] = []

        if not read_only:
            global_reasons.append("READ_ONLY_MODE_DISABLED")

        if not bootstrap_done:
            global_reasons.append("BOOTSTRAP_NOT_DONE")

        supervisor_ok = self._is_position_supervisor_ok(
            position_supervisor_snapshot=position_supervisor_snapshot,
            explicit_ok=position_supervisor_ok,
        )

        if not supervisor_ok:
            global_reasons.append("POSITION_SUPERVISOR_NOT_OK")

        for symbol in self.symbols:
            readiness = self._evaluate_symbol(
                symbol=symbol,
                bootstrap_done=bootstrap_done,
                bootstrap_successful_symbols=successful,
                bootstrap_failed_symbols=failed,
                bootstrap_watermarks=watermarks,
                watchdog_snapshot=watchdog_snapshot,
                buffer_snapshot=buffer_snapshots.get(symbol),
                position_supervisor_ok=supervisor_ok,
                read_only=read_only,
            )

            symbol_results[symbol] = readiness

            if readiness.ready:
                ready_symbols.append(symbol)
            else:
                blocked_symbols.append(symbol)

        global_ready = (
            read_only
            and bootstrap_done
            and supervisor_ok
            and len(blocked_symbols) == 0
            and len(ready_symbols) == len(self.symbols)
        )

        snapshot = ReadinessSnapshot(
            timestamp_utc=_utc_now_iso(),
            global_ready=global_ready,
            read_only=read_only,
            bootstrap_done=bootstrap_done,
            ready_symbols=ready_symbols,
            blocked_symbols=blocked_symbols,
            symbols=symbol_results,
            global_reasons=global_reasons,
        )

        self._log_snapshot(snapshot)
        self._last_snapshot = snapshot

        return snapshot

    def _evaluate_symbol(
        self,
        *,
        symbol: str,
        bootstrap_done: bool,
        bootstrap_successful_symbols: set[str],
        bootstrap_failed_symbols: set[str],
        bootstrap_watermarks: dict[str, int],
        watchdog_snapshot: Any,
        buffer_snapshot: Any,
        position_supervisor_ok: bool,
        read_only: bool,
    ) -> SymbolReadiness:
        reasons: list[str] = []

        bootstrap_ok = symbol in bootstrap_successful_symbols and symbol not in bootstrap_failed_symbols

        if not bootstrap_done:
            reasons.append("BOOTSTRAP_NOT_DONE")

        if not bootstrap_ok:
            reasons.append("BOOTSTRAP_SYMBOL_NOT_OK")

        wss_fresh = self._is_symbol_fresh(symbol, watchdog_snapshot)
        if not wss_fresh:
            reasons.append("WSS_NOT_FRESH")

        buffer_present = buffer_snapshot is not None
        if not buffer_present:
            reasons.append("BUFFER_MISSING")

        buffer_warmed = _as_bool(
            _get_first_value(
                buffer_snapshot,
                ["warmed", "is_warmed_up", "buffer_warmed"],
                False,
            )
        )
        if not buffer_warmed:
            reasons.append("BUFFER_NOT_WARMED")

        buffer_can_trade = _as_bool(
            _get_first_value(
                buffer_snapshot,
                ["can_trade", "trade_allowed"],
                False,
            )
        )

        if not read_only and not buffer_can_trade:
            reasons.append("BUFFER_CANNOT_TRADE")

        buffer_aligned = _as_bool(
            _get_first_value(
                buffer_snapshot,
                ["aligned", "is_time_aligned", "time_aligned"],
                True,
            )
        )
        if not buffer_aligned:
            reasons.append("BUFFER_NOT_ALIGNED")

        watermark_ts = _as_int_or_none(bootstrap_watermarks.get(symbol))

        buffer_last_ts = _as_int_or_none(
            _get_first_value(
                buffer_snapshot,
                [
                    "last_ts",
                    "last_timestamp_ms",
                    "last_candle_timestamp_ms",
                    "timestamp_ms",
                ],
                None,
            )
        )

        if watermark_ts is not None and buffer_last_ts is not None:
            if buffer_last_ts < watermark_ts:
                reasons.append("BUFFER_BEHIND_BOOTSTRAP_WATERMARK")

        if not position_supervisor_ok:
            reasons.append("POSITION_SUPERVISOR_NOT_OK")

        ready = (
            bootstrap_done
            and bootstrap_ok
            and wss_fresh
            and buffer_present
            and buffer_warmed
            and buffer_aligned
            and position_supervisor_ok
            and len(reasons) == 0
        )

        return SymbolReadiness(
            symbol=symbol,
            ready=ready,
            bootstrap_done=bootstrap_done,
            bootstrap_ok=bootstrap_ok,
            wss_fresh=wss_fresh,
            buffer_present=buffer_present,
            buffer_warmed=buffer_warmed,
            buffer_can_trade=buffer_can_trade,
            buffer_aligned=buffer_aligned,
            position_supervisor_ok=position_supervisor_ok,
            read_only=read_only,
            watermark_ts=watermark_ts,
            buffer_last_ts=buffer_last_ts,
            reasons=reasons,
        )

    def _is_symbol_fresh(self, symbol: str, watchdog_snapshot: Any) -> bool:
        if watchdog_snapshot is None:
            return False

        fresh_symbols = _get_value(watchdog_snapshot, "fresh_symbols", None)
        if fresh_symbols is not None:
            return symbol in set(fresh_symbols)

        stale_symbols = _get_value(watchdog_snapshot, "stale_symbols", None)
        if stale_symbols is not None and symbol in set(stale_symbols):
            return False

        never_seen_symbols = _get_value(watchdog_snapshot, "never_seen_symbols", None)
        if never_seen_symbols is not None and symbol in set(never_seen_symbols):
            return False

        per_symbol = _get_value(watchdog_snapshot, "per_symbol", None)
        if isinstance(per_symbol, dict) and symbol in per_symbol:
            state = per_symbol[symbol]
            return _as_bool(_get_value(state, "fresh", False))

        global_stale = _as_bool(_get_value(watchdog_snapshot, "global_stale", True))

        total = _get_value(watchdog_snapshot, "total", None)
        fresh = _get_value(watchdog_snapshot, "fresh", None)

        if total is not None and fresh is not None:
            try:
                return int(fresh) == int(total) and not global_stale
            except (TypeError, ValueError):
                return False

        return not global_stale

    def _is_position_supervisor_ok(
        self,
        *,
        position_supervisor_snapshot: Any | None,
        explicit_ok: bool,
    ) -> bool:
        if not explicit_ok:
            return False

        if position_supervisor_snapshot is None:
            return True

        snapshot_ok = _get_value(position_supervisor_snapshot, "ok", None)
        if snapshot_ok is not None and not _as_bool(snapshot_ok):
            return False

        error = _get_value(position_supervisor_snapshot, "error", None)
        if error:
            return False

        return True

    def _log_snapshot(self, snapshot: ReadinessSnapshot) -> None:
        for symbol, readiness in snapshot.symbols.items():
            previous = self._last_symbol_states.get(symbol)
            current = readiness.ready

            if previous is None or previous != current:
                if current:
                    self.logger.warning(
                        "READINESS GATE SYMBOL READY | %s | watermark_ts=%s | buffer_last_ts=%s | buffer_can_trade=%s | read_only=%s",
                        symbol,
                        readiness.watermark_ts,
                        readiness.buffer_last_ts,
                        readiness.buffer_can_trade,
                        readiness.read_only,
                    )
                else:
                    self.logger.warning(
                        "READINESS GATE SYMBOL BLOCKED | %s | reasons=%s | watermark_ts=%s | buffer_last_ts=%s | buffer_can_trade=%s | read_only=%s",
                        symbol,
                        readiness.reasons,
                        readiness.watermark_ts,
                        readiness.buffer_last_ts,
                        readiness.buffer_can_trade,
                        readiness.read_only,
                    )

            self._last_symbol_states[symbol] = current

        if self.log_every_evaluation:
            reasons_by_symbol = {
                symbol: readiness.reasons
                for symbol, readiness in snapshot.symbols.items()
                if readiness.reasons
            }

            self.logger.warning(
                "READINESS GATE SNAPSHOT | global_ready=%s | ready=%s | blocked=%s | ready_symbols=%s | blocked_symbols=%s | reasons=%s | symbol_reasons=%s",
                snapshot.global_ready,
                len(snapshot.ready_symbols),
                len(snapshot.blocked_symbols),
                snapshot.ready_symbols,
                snapshot.blocked_symbols,
                snapshot.global_reasons,
                reasons_by_symbol,
            )