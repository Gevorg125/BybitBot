from __future__ import annotations

import logging
import statistics
import time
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


def _as_float_or_none(value: Any) -> float | None:
    if value is None:
        return None

    try:
        return float(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class SignalDecision:
    symbol: str
    decision: str
    reason: str
    ready: bool
    read_only: bool
    trade_intent: bool
    candles_used: int
    buffer_count: int | None
    buffer_can_trade: bool
    last_ts: int | None
    last_close: float | None
    fast_ma: float | None
    slow_ma: float | None
    trend_bias: str
    generated_at_utc: str
    diagnostics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "decision": self.decision,
            "reason": self.reason,
            "ready": self.ready,
            "read_only": self.read_only,
            "trade_intent": self.trade_intent,
            "candles_used": self.candles_used,
            "buffer_count": self.buffer_count,
            "buffer_can_trade": self.buffer_can_trade,
            "last_ts": self.last_ts,
            "last_close": self.last_close,
            "fast_ma": self.fast_ma,
            "slow_ma": self.slow_ma,
            "trend_bias": self.trend_bias,
            "generated_at_utc": self.generated_at_utc,
            "diagnostics": dict(self.diagnostics),
        }


@dataclass(frozen=True)
class SignalEngineSnapshot:
    timestamp_utc: str
    global_ready_input: bool
    read_only: bool
    decisions: dict[str, SignalDecision]
    ready_symbols: list[str]
    blocked_symbols: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp_utc": self.timestamp_utc,
            "global_ready_input": self.global_ready_input,
            "read_only": self.read_only,
            "ready_symbols": list(self.ready_symbols),
            "blocked_symbols": list(self.blocked_symbols),
            "decisions": {
                symbol: decision.to_dict()
                for symbol, decision in self.decisions.items()
            },
        }


class ReadOnlySignalEngineSkeleton:
    """
    V6 read-only signal engine skeleton.

    Guarantees:
    - never sends orders;
    - never closes positions;
    - never changes TP/SL;
    - never emits executable BUY/SELL orders;
    - only emits diagnostic OBSERVE/HOLD decisions.

    Important distinction:
    - buffer_can_trade is logged as an execution-safety diagnostic.
    - buffer_can_trade=False does not block read-only observation.
    """

    def __init__(
        self,
        *,
        symbols: list[str],
        market_buffers: Any,
        logger: logging.Logger | None = None,
        min_candles: int = 20,
        fast_window: int = 5,
        slow_window: int = 20,
        log_interval_seconds: float = 30.0,
    ) -> None:
        if not symbols:
            raise ValueError("ReadOnlySignalEngineSkeleton requires at least one symbol")

        if fast_window <= 0:
            raise ValueError("fast_window must be positive")

        if slow_window <= 0:
            raise ValueError("slow_window must be positive")

        if fast_window > slow_window:
            raise ValueError("fast_window must be <= slow_window")

        if min_candles < slow_window:
            min_candles = slow_window

        self.symbols = list(symbols)
        self.market_buffers = market_buffers
        self.logger = logger or logging.getLogger(__name__)
        self.min_candles = int(min_candles)
        self.fast_window = int(fast_window)
        self.slow_window = int(slow_window)
        self.log_interval_seconds = float(log_interval_seconds)

        self._last_snapshot: SignalEngineSnapshot | None = None
        self._last_log_monotonic: dict[str, float] = {}
        self._last_blocked_log_monotonic: float | None = None
        self._last_global_ready: bool | None = None

    @property
    def last_snapshot(self) -> SignalEngineSnapshot | None:
        return self._last_snapshot

    def evaluate(
        self,
        *,
        readiness_snapshot: Any,
        buffer_snapshots: dict[str, Any],
        watchdog_snapshot: Any | None = None,
        position_supervisor_snapshot: Any | None = None,
    ) -> SignalEngineSnapshot:
        global_ready = _as_bool(
            _get_first_value(
                readiness_snapshot,
                ["global_ready", "ready"],
                False,
            )
        )

        ready_symbols = list(
            _get_first_value(
                readiness_snapshot,
                ["ready_symbols"],
                [],
            )
            or []
        )

        decisions: dict[str, SignalDecision] = {}

        if not global_ready:
            for symbol in self.symbols:
                decisions[symbol] = self._blocked_decision(
                    symbol=symbol,
                    reason="READINESS_GATE_NOT_READY",
                    buffer_snapshot=buffer_snapshots.get(symbol),
                    readiness_snapshot=readiness_snapshot,
                    watchdog_snapshot=watchdog_snapshot,
                    position_supervisor_snapshot=position_supervisor_snapshot,
                )

            snapshot = SignalEngineSnapshot(
                timestamp_utc=_utc_now_iso(),
                global_ready_input=False,
                read_only=True,
                decisions=decisions,
                ready_symbols=[],
                blocked_symbols=self.symbols,
            )

            self._log_blocked(snapshot)
            self._last_snapshot = snapshot
            self._last_global_ready = False
            return snapshot

        for symbol in self.symbols:
            if symbol not in ready_symbols:
                decisions[symbol] = self._blocked_decision(
                    symbol=symbol,
                    reason="SYMBOL_NOT_READY",
                    buffer_snapshot=buffer_snapshots.get(symbol),
                    readiness_snapshot=readiness_snapshot,
                    watchdog_snapshot=watchdog_snapshot,
                    position_supervisor_snapshot=position_supervisor_snapshot,
                )
                continue

            decisions[symbol] = self._build_symbol_decision(
                symbol=symbol,
                buffer_snapshot=buffer_snapshots.get(symbol),
                readiness_snapshot=readiness_snapshot,
                watchdog_snapshot=watchdog_snapshot,
                position_supervisor_snapshot=position_supervisor_snapshot,
            )

        snapshot = SignalEngineSnapshot(
            timestamp_utc=_utc_now_iso(),
            global_ready_input=True,
            read_only=True,
            decisions=decisions,
            ready_symbols=[
                symbol
                for symbol, decision in decisions.items()
                if decision.ready
            ],
            blocked_symbols=[
                symbol
                for symbol, decision in decisions.items()
                if not decision.ready
            ],
        )

        self._log_snapshot(snapshot)
        self._last_snapshot = snapshot
        self._last_global_ready = True
        return snapshot

    def _build_symbol_decision(
        self,
        *,
        symbol: str,
        buffer_snapshot: Any,
        readiness_snapshot: Any,
        watchdog_snapshot: Any | None,
        position_supervisor_snapshot: Any | None,
    ) -> SignalDecision:
        buffer_count = _as_int_or_none(
            _get_first_value(
                buffer_snapshot,
                ["count", "closed_candles_count"],
                None,
            )
        )

        warmed = _as_bool(
            _get_first_value(
                buffer_snapshot,
                ["warmed", "is_warmed_up"],
                False,
            )
        )

        can_trade = _as_bool(
            _get_first_value(
                buffer_snapshot,
                ["can_trade"],
                False,
            )
        )

        aligned = _as_bool(
            _get_first_value(
                buffer_snapshot,
                ["aligned", "is_time_aligned"],
                True,
            )
        )

        last_ts_from_snapshot = _as_int_or_none(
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

        if not warmed:
            return self._diagnostic_decision(
                symbol=symbol,
                decision="OBSERVE",
                reason="BUFFER_NOT_WARMED",
                ready=False,
                candles=[],
                buffer_count=buffer_count,
                buffer_can_trade=can_trade,
                last_ts=last_ts_from_snapshot,
                diagnostics={
                    "warmed": warmed,
                    "can_trade": can_trade,
                    "aligned": aligned,
                },
            )

        if not aligned:
            return self._diagnostic_decision(
                symbol=symbol,
                decision="OBSERVE",
                reason="BUFFER_NOT_ALIGNED",
                ready=False,
                candles=[],
                buffer_count=buffer_count,
                buffer_can_trade=can_trade,
                last_ts=last_ts_from_snapshot,
                diagnostics={
                    "warmed": warmed,
                    "can_trade": can_trade,
                    "aligned": aligned,
                },
            )

        candles = self._get_recent_closed_candles(
            symbol=symbol,
            limit=max(self.min_candles, self.slow_window),
        )

        if len(candles) < self.slow_window:
            return self._diagnostic_decision(
                symbol=symbol,
                decision="OBSERVE",
                reason="BUFFER_READY_CANDLE_EXPORT_UNAVAILABLE",
                ready=True,
                candles=candles,
                buffer_count=buffer_count,
                buffer_can_trade=can_trade,
                last_ts=last_ts_from_snapshot,
                diagnostics={
                    "warmed": warmed,
                    "can_trade": can_trade,
                    "aligned": aligned,
                    "required_candles": self.slow_window,
                    "exported_candles": len(candles),
                    "readiness_global_ready": _get_value(readiness_snapshot, "global_ready", None),
                    "watchdog_global_stale": _get_value(watchdog_snapshot, "global_stale", None),
                    "position_supervisor_ok": _get_value(position_supervisor_snapshot, "ok", None),
                },
            )

        closes = [
            close
            for close in [
                _as_float_or_none(
                    _get_first_value(candle, ["close", "c"], None)
                )
                for candle in candles
            ]
            if close is not None
        ]

        if len(closes) < self.slow_window:
            return self._diagnostic_decision(
                symbol=symbol,
                decision="OBSERVE",
                reason="CANDLE_CLOSE_VALUES_UNAVAILABLE",
                ready=True,
                candles=candles,
                buffer_count=buffer_count,
                buffer_can_trade=can_trade,
                last_ts=last_ts_from_snapshot,
                diagnostics={
                    "required_closes": self.slow_window,
                    "available_closes": len(closes),
                    "can_trade": can_trade,
                },
            )

        fast_values = closes[-self.fast_window :]
        slow_values = closes[-self.slow_window :]

        fast_ma = statistics.fmean(fast_values)
        slow_ma = statistics.fmean(slow_values)
        last_close = closes[-1]

        if fast_ma > slow_ma:
            trend_bias = "UP"
        elif fast_ma < slow_ma:
            trend_bias = "DOWN"
        else:
            trend_bias = "FLAT"

        last_ts = self._last_candle_ts(candles) or last_ts_from_snapshot

        return SignalDecision(
            symbol=symbol,
            decision="HOLD",
            reason="READ_ONLY_SIGNAL_ENGINE_NO_TRADE_INTENT",
            ready=True,
            read_only=True,
            trade_intent=False,
            candles_used=len(candles),
            buffer_count=buffer_count,
            buffer_can_trade=can_trade,
            last_ts=last_ts,
            last_close=last_close,
            fast_ma=round(fast_ma, 8),
            slow_ma=round(slow_ma, 8),
            trend_bias=trend_bias,
            generated_at_utc=_utc_now_iso(),
            diagnostics={
                "fast_window": self.fast_window,
                "slow_window": self.slow_window,
                "min_candles": self.min_candles,
                "warmed": warmed,
                "can_trade": can_trade,
                "aligned": aligned,
            },
        )

    def _blocked_decision(
        self,
        *,
        symbol: str,
        reason: str,
        buffer_snapshot: Any,
        readiness_snapshot: Any,
        watchdog_snapshot: Any | None,
        position_supervisor_snapshot: Any | None,
    ) -> SignalDecision:
        buffer_count = _as_int_or_none(
            _get_first_value(
                buffer_snapshot,
                ["count", "closed_candles_count"],
                None,
            )
        )

        can_trade = _as_bool(
            _get_first_value(
                buffer_snapshot,
                ["can_trade"],
                False,
            )
        )

        last_ts = _as_int_or_none(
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

        return SignalDecision(
            symbol=symbol,
            decision="OBSERVE",
            reason=reason,
            ready=False,
            read_only=True,
            trade_intent=False,
            candles_used=0,
            buffer_count=buffer_count,
            buffer_can_trade=can_trade,
            last_ts=last_ts,
            last_close=None,
            fast_ma=None,
            slow_ma=None,
            trend_bias="UNKNOWN",
            generated_at_utc=_utc_now_iso(),
            diagnostics={
                "readiness_global_ready": _get_value(readiness_snapshot, "global_ready", None),
                "watchdog_global_stale": _get_value(watchdog_snapshot, "global_stale", None),
                "position_supervisor_ok": _get_value(position_supervisor_snapshot, "ok", None),
            },
        )

    def _diagnostic_decision(
        self,
        *,
        symbol: str,
        decision: str,
        reason: str,
        ready: bool,
        candles: list[dict[str, Any]],
        buffer_count: int | None,
        buffer_can_trade: bool,
        last_ts: int | None,
        diagnostics: dict[str, Any],
    ) -> SignalDecision:
        last_close: float | None = None

        if candles:
            last_close = _as_float_or_none(
                _get_first_value(candles[-1], ["close", "c"], None)
            )

        return SignalDecision(
            symbol=symbol,
            decision=decision,
            reason=reason,
            ready=ready,
            read_only=True,
            trade_intent=False,
            candles_used=len(candles),
            buffer_count=buffer_count,
            buffer_can_trade=buffer_can_trade,
            last_ts=self._last_candle_ts(candles) or last_ts,
            last_close=last_close,
            fast_ma=None,
            slow_ma=None,
            trend_bias="UNKNOWN",
            generated_at_utc=_utc_now_iso(),
            diagnostics=dict(diagnostics),
        )

    def _get_recent_closed_candles(self, *, symbol: str, limit: int) -> list[dict[str, Any]]:
        method_names = [
            "get_recent_closed_candles",
            "recent_closed_candles",
            "get_closed_candles",
            "closed_candles",
            "get_recent_candles",
            "recent_candles",
            "get_candles",
            "candles",
        ]

        for method_name in method_names:
            method = getattr(self.market_buffers, method_name, None)

            if not callable(method):
                continue

            call_attempts = [
                lambda: method(symbol=symbol, limit=limit),
                lambda: method(symbol, limit),
                lambda: method(symbol=symbol),
                lambda: method(symbol),
            ]

            for call in call_attempts:
                try:
                    raw = call()
                    candles = self._normalize_candles(raw)
                    if candles:
                        return candles[-limit:]
                except TypeError:
                    continue
                except Exception:
                    self.logger.exception(
                        "SIGNAL ENGINE CANDLE READ FAILED | %s | method=%s",
                        symbol,
                        method_name,
                    )
                    return []

        return []

    def _normalize_candles(self, raw: Any) -> list[dict[str, Any]]:
        if raw is None:
            return []

        if isinstance(raw, dict):
            for key in ["candles", "closed_candles", "data", "items", "rows"]:
                value = raw.get(key)
                if isinstance(value, list):
                    return [self._candle_to_dict(item) for item in value]

            if "close" in raw or "c" in raw:
                return [self._candle_to_dict(raw)]

            return []

        if isinstance(raw, list):
            return [self._candle_to_dict(item) for item in raw]

        if isinstance(raw, tuple):
            return [self._candle_to_dict(item) for item in raw]

        if hasattr(raw, "to_list") and callable(raw.to_list):
            value = raw.to_list()
            if isinstance(value, list):
                return [self._candle_to_dict(item) for item in value]

        return []

    @staticmethod
    def _candle_to_dict(candle: Any) -> dict[str, Any]:
        if candle is None:
            return {}

        if isinstance(candle, dict):
            return dict(candle)

        if hasattr(candle, "to_dict") and callable(candle.to_dict):
            return dict(candle.to_dict())

        result: dict[str, Any] = {}

        for key in [
            "symbol",
            "timestamp",
            "timestamp_ms",
            "start",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "turnover",
            "confirm",
            "is_final",
            "is_synthetic",
        ]:
            if hasattr(candle, key):
                result[key] = getattr(candle, key)

        return result

    @staticmethod
    def _last_candle_ts(candles: list[dict[str, Any]]) -> int | None:
        if not candles:
            return None

        return _as_int_or_none(
            _get_first_value(
                candles[-1],
                [
                    "timestamp_ms",
                    "timestamp",
                    "start",
                    "last_ts",
                    "last_timestamp_ms",
                ],
                None,
            )
        )

    def _log_blocked(self, snapshot: SignalEngineSnapshot) -> None:
        should_log = False
        now = time.monotonic()

        if self._last_global_ready is not False:
            should_log = True

        if self._last_blocked_log_monotonic is None:
            should_log = True
        elif now - self._last_blocked_log_monotonic >= self.log_interval_seconds:
            should_log = True

        if not should_log:
            return

        self._last_blocked_log_monotonic = now

        reasons = {
            symbol: decision.reason
            for symbol, decision in snapshot.decisions.items()
        }

        self.logger.warning(
            "SIGNAL ENGINE BLOCKED | global_ready_input=%s | blocked_symbols=%s | reasons=%s | read_only=%s",
            snapshot.global_ready_input,
            snapshot.blocked_symbols,
            reasons,
            snapshot.read_only,
        )

    def _log_snapshot(self, snapshot: SignalEngineSnapshot) -> None:
        for symbol, decision in snapshot.decisions.items():
            if not self._should_log_symbol(symbol):
                continue

            self.logger.warning(
                "SIGNAL ENGINE DECISION | %s | decision=%s | reason=%s | ready=%s | read_only=%s | trade_intent=%s | candles=%s | buffer_count=%s | buffer_can_trade=%s | last_ts=%s | last_close=%s | fast_ma=%s | slow_ma=%s | trend_bias=%s",
                symbol,
                decision.decision,
                decision.reason,
                decision.ready,
                decision.read_only,
                decision.trade_intent,
                decision.candles_used,
                decision.buffer_count,
                decision.buffer_can_trade,
                decision.last_ts,
                decision.last_close,
                decision.fast_ma,
                decision.slow_ma,
                decision.trend_bias,
            )

        self.logger.warning(
            "SIGNAL ENGINE SNAPSHOT | global_ready_input=%s | ready_symbols=%s | blocked_symbols=%s | read_only=%s",
            snapshot.global_ready_input,
            snapshot.ready_symbols,
            snapshot.blocked_symbols,
            snapshot.read_only,
        )

    def _should_log_symbol(self, symbol: str) -> bool:
        now = time.monotonic()
        previous = self._last_log_monotonic.get(symbol)

        if previous is None or now - previous >= self.log_interval_seconds:
            self._last_log_monotonic[symbol] = now
            return True

        return False