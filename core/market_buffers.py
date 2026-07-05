from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any


DEFAULT_TIMEFRAME = "1m"
DEFAULT_INTERVAL_MS = 60_000
DEFAULT_MIN_HISTORY_CANDLES = 3

TIMEFRAME_TO_INTERVAL_MS: dict[str, int] = {
    "1m": 60_000,
    "3m": 180_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}

TIMEFRAME_TO_MS = TIMEFRAME_TO_INTERVAL_MS


def now_ms() -> int:
    return int(time.time() * 1000)


def timeframe_to_ms(timeframe: str) -> int:
    if timeframe in TIMEFRAME_TO_INTERVAL_MS:
        return TIMEFRAME_TO_INTERVAL_MS[timeframe]

    if timeframe.endswith("m"):
        return int(timeframe[:-1]) * 60_000

    if timeframe.endswith("h"):
        return int(timeframe[:-1]) * 3_600_000

    if timeframe.endswith("d"):
        return int(timeframe[:-1]) * 86_400_000

    raise ValueError(f"Unsupported timeframe: {timeframe}")


@dataclass(frozen=True)
class BufferWriteResult:
    written: bool
    action: str
    symbol: str
    timestamp_ms: int
    message: str = ""


@dataclass(frozen=True)
class BatchBufferWriteResult:
    written: int
    action: str
    symbol: str
    first_timestamp_ms: int | None
    last_timestamp_ms: int | None
    message: str = ""


@dataclass(frozen=True)
class MarketCandle:
    symbol: str
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    turnover: float = 0.0
    confirm: bool = True
    is_final: bool = True
    is_synthetic: bool = False
    source: str = "UNKNOWN"
    raw: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "timestamp_ms": self.timestamp_ms,
            "timestamp": self.timestamp_ms,
            "start": self.timestamp_ms,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "turnover": self.turnover,
            "confirm": self.confirm,
            "is_final": self.is_final,
            "is_synthetic": self.is_synthetic,
            "source": self.source,
        }


ClosedCandle = MarketCandle
Candle = MarketCandle


@dataclass(frozen=True)
class MarketBufferSnapshot:
    symbol: str
    count: int
    buffer_version: int
    is_time_aligned: bool
    is_warmed_up: bool
    can_trade: bool
    synthetic_ratio: float
    last_candle_is_synthetic: bool
    last_candle_is_final: bool
    last_timestamp_ms: int | None
    timestamp_array: tuple[int, ...] = field(default_factory=tuple)
    open_array: tuple[float, ...] = field(default_factory=tuple)
    high_array: tuple[float, ...] = field(default_factory=tuple)
    low_array: tuple[float, ...] = field(default_factory=tuple)
    close_array: tuple[float, ...] = field(default_factory=tuple)
    volume_array: tuple[float, ...] = field(default_factory=tuple)

    @property
    def closed_candles_count(self) -> int:
        return self.count

    @property
    def buffer_count(self) -> int:
        return self.count

    @property
    def version(self) -> int:
        return self.buffer_version

    @property
    def aligned(self) -> bool:
        return self.is_time_aligned

    @property
    def warmed(self) -> bool:
        return self.is_warmed_up

    @property
    def ready(self) -> bool:
        return self.can_trade

    @property
    def is_ready_for_trading(self) -> bool:
        return self.can_trade

    @property
    def is_ready(self) -> bool:
        return self.can_trade

    @property
    def last_ts(self) -> int | None:
        return self.last_timestamp_ms

    @property
    def last_timestamp(self) -> int | None:
        return self.last_timestamp_ms

    @property
    def last_candle_timestamp_ms(self) -> int | None:
        return self.last_timestamp_ms

    @property
    def last_closed_candle_timestamp_ms(self) -> int | None:
        return self.last_timestamp_ms

    @property
    def synthetic_ratio_lookback(self) -> float:
        return self.synthetic_ratio

    @property
    def synthetic_ratio_window(self) -> float:
        return self.synthetic_ratio

    @property
    def synthetic_ratio_full_buffer(self) -> float:
        return self.synthetic_ratio

    @property
    def last_close(self) -> float | None:
        if not self.close_array:
            return None
        return float(self.close_array[-1])

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "count": self.count,
            "buffer_count": self.count,
            "closed_candles_count": self.count,
            "buffer_version": self.buffer_version,
            "version": self.buffer_version,
            "is_time_aligned": self.is_time_aligned,
            "aligned": self.is_time_aligned,
            "is_warmed_up": self.is_warmed_up,
            "warmed": self.is_warmed_up,
            "can_trade": self.can_trade,
            "ready": self.ready,
            "is_ready": self.is_ready,
            "is_ready_for_trading": self.is_ready_for_trading,
            "synthetic_ratio": self.synthetic_ratio,
            "synthetic_ratio_lookback": self.synthetic_ratio_lookback,
            "synthetic_ratio_window": self.synthetic_ratio_window,
            "synthetic_ratio_full_buffer": self.synthetic_ratio_full_buffer,
            "last_candle_is_synthetic": self.last_candle_is_synthetic,
            "last_candle_is_final": self.last_candle_is_final,
            "last_timestamp_ms": self.last_timestamp_ms,
            "last_timestamp": self.last_timestamp,
            "last_ts": self.last_timestamp_ms,
            "last_candle_timestamp_ms": self.last_timestamp_ms,
            "last_closed_candle_timestamp_ms": self.last_timestamp_ms,
            "last_close": self.last_close,
            "timestamp_array": list(self.timestamp_array),
            "open_array": list(self.open_array),
            "high_array": list(self.high_array),
            "low_array": list(self.low_array),
            "close_array": list(self.close_array),
            "volume_array": list(self.volume_array),
        }

    def __getitem__(self, key: str) -> Any:
        return self.to_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.to_dict().get(key, default)

    def keys(self):
        return self.to_dict().keys()

    def values(self):
        return self.to_dict().values()

    def items(self):
        return self.to_dict().items()


BufferSnapshot = MarketBufferSnapshot


@dataclass
class _SymbolBuffer:
    symbol: str
    timeframe_ms: int
    min_history_candles: int
    max_candles: int | None = None
    closed: list[MarketCandle] = field(default_factory=list)
    unfinalized: MarketCandle | None = None
    version: int = 0

    def snapshot(self) -> MarketBufferSnapshot:
        count = len(self.closed)
        last = self.closed[-1] if self.closed else None

        synthetic_count = sum(1 for candle in self.closed if candle.is_synthetic)
        synthetic_ratio = synthetic_count / count if count else 0.0

        is_time_aligned = self._is_time_aligned()
        is_warmed_up = count >= self.min_history_candles

        last_candle_is_synthetic = bool(last.is_synthetic) if last else False
        last_candle_is_final = bool(last.is_final) if last else False
        last_timestamp_ms = int(last.timestamp_ms) if last else None

        has_newer_unfinalized = (
            self.unfinalized is not None
            and last is not None
            and self.unfinalized.timestamp_ms > last.timestamp_ms
        )

        can_trade = (
            is_warmed_up
            and is_time_aligned
            and last is not None
            and last.is_final
            and not last.is_synthetic
            and not has_newer_unfinalized
        )

        return MarketBufferSnapshot(
            symbol=self.symbol,
            count=count,
            buffer_version=self.version,
            is_time_aligned=is_time_aligned,
            is_warmed_up=is_warmed_up,
            can_trade=can_trade,
            synthetic_ratio=synthetic_ratio,
            last_candle_is_synthetic=last_candle_is_synthetic,
            last_candle_is_final=last_candle_is_final,
            last_timestamp_ms=last_timestamp_ms,
            timestamp_array=tuple(int(candle.timestamp_ms) for candle in self.closed),
            open_array=tuple(float(candle.open) for candle in self.closed),
            high_array=tuple(float(candle.high) for candle in self.closed),
            low_array=tuple(float(candle.low) for candle in self.closed),
            close_array=tuple(float(candle.close) for candle in self.closed),
            volume_array=tuple(float(candle.volume) for candle in self.closed),
        )

    def _is_time_aligned(self) -> bool:
        if len(self.closed) <= 1:
            return True

        timestamps = [candle.timestamp_ms for candle in self.closed]

        for previous, current in zip(timestamps, timestamps[1:]):
            if current - previous != self.timeframe_ms:
                return False

        return True

    def trim_if_needed(self) -> None:
        if self.max_candles is None:
            return

        if self.max_candles <= 0:
            return

        overflow = len(self.closed) - self.max_candles
        if overflow > 0:
            del self.closed[:overflow]


class MarketBufferStore:
    """
    Closed-candle buffer store for V6.

    Guarantees:
    - live/unfinalized candles are NOT inserted into the finalized closed buffer;
    - only closed/final candles are appended as real candles;
    - gaps are filled with synthetic candles;
    - synthetic candles can be overwritten later by real candles;
    - all export methods are read-only and return copies/dicts;
    - this component never sends orders and never changes positions.
    """

    def __init__(
        self,
        symbols: list[str] | tuple[str, ...] | None = None,
        timeframe: str = DEFAULT_TIMEFRAME,
        min_history_candles: int | None = None,
        warmup_candles: int | None = None,
        max_candles: int | None = None,
        buffer_size: int | None = None,
        max_market_data_stale_seconds: int | float | None = None,
        **kwargs: Any,
    ) -> None:
        self.symbols = list(symbols or [])
        self.timeframe = timeframe
        self.timeframe_ms = timeframe_to_ms(timeframe)

        self.min_history_candles = int(
            min_history_candles
            if min_history_candles is not None
            else warmup_candles
            if warmup_candles is not None
            else DEFAULT_MIN_HISTORY_CANDLES
        )

        if max_candles is None and buffer_size is not None:
            max_candles = int(buffer_size)

        self.max_candles = max_candles
        self.buffer_size = max_candles
        self.max_market_data_stale_seconds = max_market_data_stale_seconds
        self.extra_kwargs = dict(kwargs)

        self._buffers: dict[str, _SymbolBuffer] = {
            symbol: _SymbolBuffer(
                symbol=symbol,
                timeframe_ms=self.timeframe_ms,
                min_history_candles=self.min_history_candles,
                max_candles=self.max_candles,
            )
            for symbol in self.symbols
        }

    def store_unfinalized_candle(
        self,
        symbol: str | None = None,
        candle: Any | None = None,
        **kwargs: Any,
    ) -> BufferWriteResult:
        symbol, candle = self._resolve_symbol_and_candle(symbol, candle, kwargs)
        normalized = self._normalize_candle(
            symbol=symbol,
            candle=candle,
            is_final=False,
            is_synthetic=False,
            source="WSS_LIVE",
        )

        buffer = self._get_or_create_buffer(symbol)
        buffer.unfinalized = normalized
        buffer.version += 1

        return BufferWriteResult(
            written=False,
            action="UNFINALIZED_CANDLE_STORED",
            symbol=symbol,
            timestamp_ms=normalized.timestamp_ms,
            message="not inserted into finalized buffer",
        )

    update_unfinalized_candle = store_unfinalized_candle
    append_unfinalized_candle = store_unfinalized_candle
    put_live_candle = store_unfinalized_candle
    on_live_candle = store_unfinalized_candle
    append_live_candle = store_unfinalized_candle
    update_live_candle = store_unfinalized_candle
    store_live_candle = store_unfinalized_candle

    def append_closed_candle(
        self,
        symbol: str | None = None,
        candle: Any | None = None,
        **kwargs: Any,
    ) -> BufferWriteResult:
        symbol, candle = self._resolve_symbol_and_candle(symbol, candle, kwargs)
        normalized = self._normalize_candle(
            symbol=symbol,
            candle=candle,
            is_final=True,
            is_synthetic=False,
            source="REAL",
        )

        buffer = self._get_or_create_buffer(symbol)

        existing_index = self._find_index(buffer.closed, normalized.timestamp_ms)
        if existing_index is not None:
            existing = buffer.closed[existing_index]

            if existing.is_synthetic:
                buffer.closed[existing_index] = normalized
                buffer.closed.sort(key=lambda item: item.timestamp_ms)
                buffer.version += 1
                buffer.trim_if_needed()
                self._clear_unfinalized_if_matches_or_older(buffer, normalized.timestamp_ms)

                return BufferWriteResult(
                    written=True,
                    action="SYNTHETIC_CANDLE_OVERWRITTEN",
                    symbol=symbol,
                    timestamp_ms=normalized.timestamp_ms,
                    message="",
                )

            return BufferWriteResult(
                written=False,
                action="DUPLICATE_CANDLE_IGNORED",
                symbol=symbol,
                timestamp_ms=normalized.timestamp_ms,
                message="real candle already exists",
            )

        if not buffer.closed:
            buffer.closed.append(normalized)
            buffer.closed.sort(key=lambda item: item.timestamp_ms)
            buffer.version += 1
            buffer.trim_if_needed()
            self._clear_unfinalized_if_matches_or_older(buffer, normalized.timestamp_ms)

            return BufferWriteResult(
                written=True,
                action="REAL_CANDLE_APPENDED",
                symbol=symbol,
                timestamp_ms=normalized.timestamp_ms,
                message="",
            )

        last = buffer.closed[-1]

        if normalized.timestamp_ms <= last.timestamp_ms:
            buffer.closed.append(normalized)
            buffer.closed.sort(key=lambda item: item.timestamp_ms)
            buffer.version += 1
            buffer.trim_if_needed()
            self._clear_unfinalized_if_matches_or_older(buffer, normalized.timestamp_ms)

            return BufferWriteResult(
                written=True,
                action="REAL_CANDLE_INSERTED_OUT_OF_ORDER",
                symbol=symbol,
                timestamp_ms=normalized.timestamp_ms,
                message="",
            )

        expected_next_ts = last.timestamp_ms + self.timeframe_ms

        if normalized.timestamp_ms == expected_next_ts:
            buffer.closed.append(normalized)
            buffer.version += 1
            buffer.trim_if_needed()
            self._clear_unfinalized_if_matches_or_older(buffer, normalized.timestamp_ms)

            return BufferWriteResult(
                written=True,
                action="REAL_CANDLE_APPENDED",
                symbol=symbol,
                timestamp_ms=normalized.timestamp_ms,
                message="",
            )

        missing_count = max(
            0,
            int((normalized.timestamp_ms - expected_next_ts) // self.timeframe_ms),
        )

        synthetic_candles = self._build_synthetic_gap_candles(
            symbol=symbol,
            previous=last,
            first_missing_ts=expected_next_ts,
            missing_count=missing_count,
        )

        for synthetic in synthetic_candles:
            buffer.closed.append(synthetic)
            buffer.version += 1

        buffer.closed.append(normalized)
        buffer.version += 1
        buffer.trim_if_needed()
        self._clear_unfinalized_if_matches_or_older(buffer, normalized.timestamp_ms)

        if missing_count > 0:
            return BufferWriteResult(
                written=True,
                action="GAP_FILLED_AND_REAL_CANDLE_APPENDED",
                symbol=symbol,
                timestamp_ms=normalized.timestamp_ms,
                message=f"missing_count={missing_count}",
            )

        return BufferWriteResult(
            written=True,
            action="REAL_CANDLE_APPENDED",
            symbol=symbol,
            timestamp_ms=normalized.timestamp_ms,
            message="",
        )

    append_real_candle = append_closed_candle
    store_closed_candle = append_closed_candle
    on_closed_candle = append_closed_candle
    add_closed_candle = append_closed_candle
    put_closed_candle = append_closed_candle
    append_candle = append_closed_candle

    def append_closed_candles(
        self,
        symbol: str | None = None,
        candles: Any | None = None,
        **kwargs: Any,
    ) -> BatchBufferWriteResult:
        symbol, rows = self._resolve_symbol_and_candles(symbol, candles, kwargs)

        written = 0
        first_ts: int | None = None
        last_ts: int | None = None

        for row in rows:
            result = self.append_closed_candle(symbol=symbol, candle=row)

            if first_ts is None:
                first_ts = result.timestamp_ms

            last_ts = result.timestamp_ms

            if result.written:
                written += 1

        return BatchBufferWriteResult(
            written=written,
            action="BATCH_CLOSED_CANDLES_APPENDED",
            symbol=symbol,
            first_timestamp_ms=first_ts,
            last_timestamp_ms=last_ts,
            message=f"rows={len(rows)}",
        )

    extend_closed_candles = append_closed_candles
    add_closed_candles = append_closed_candles
    store_closed_candles = append_closed_candles
    on_closed_candles = append_closed_candles
    put_closed_candles = append_closed_candles
    append_candles = append_closed_candles
    add_candles = append_closed_candles
    put_candles = append_closed_candles
    load_closed_candles = append_closed_candles
    seed_closed_candles = append_closed_candles
    bootstrap_closed_candles = append_closed_candles
    load_bootstrap_candles = append_closed_candles
    append_ohlcv = append_closed_candles
    append_ohlcv_rows = append_closed_candles
    load_ohlcv = append_closed_candles

    def replace_closed_candles(
        self,
        symbol: str | None = None,
        candles: Any | None = None,
        **kwargs: Any,
    ) -> BatchBufferWriteResult:
        symbol, rows = self._resolve_symbol_and_candles(symbol, candles, kwargs)

        buffer = self._get_or_create_buffer(symbol)
        buffer.closed = []
        buffer.unfinalized = None
        buffer.version += 1

        result = self.append_closed_candles(symbol=symbol, candles=rows)

        return BatchBufferWriteResult(
            written=result.written,
            action="BATCH_CLOSED_CANDLES_REPLACED",
            symbol=symbol,
            first_timestamp_ms=result.first_timestamp_ms,
            last_timestamp_ms=result.last_timestamp_ms,
            message=result.message,
        )

    set_closed_candles = replace_closed_candles
    reset_closed_candles = replace_closed_candles
    bootstrap_symbol = replace_closed_candles
    warmup_symbol = replace_closed_candles
    bootstrap = replace_closed_candles
    warmup = replace_closed_candles

    def get_snapshot(self, symbol: str) -> MarketBufferSnapshot:
        return self._get_or_create_buffer(symbol).snapshot()

    snapshot = get_snapshot
    get_buffer_snapshot = get_snapshot
    buffer_snapshot = get_snapshot

    def get_snapshots(self) -> dict[str, MarketBufferSnapshot]:
        return {
            symbol: buffer.snapshot()
            for symbol, buffer in self._buffers.items()
        }

    snapshot_all = get_snapshots
    get_all_snapshots = get_snapshots
    snapshots = get_snapshots

    def get_recent_closed_candles(
        self,
        symbol: str,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        buffer = self._get_or_create_buffer(symbol)

        if limit is None:
            limit = len(buffer.closed)

        limit = int(limit)

        if limit <= 0:
            return []

        return [
            candle.to_dict()
            for candle in buffer.closed[-limit:]
            if candle.is_final
        ]

    recent_closed_candles = get_recent_closed_candles
    get_recent_candles = get_recent_closed_candles
    recent_candles = get_recent_closed_candles

    def get_closed_candles(
        self,
        symbol: str,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        buffer = self._get_or_create_buffer(symbol)

        candles = [
            candle.to_dict()
            for candle in buffer.closed
            if candle.is_final
        ]

        if limit is None:
            return candles

        limit = int(limit)
        if limit <= 0:
            return []

        return candles[-limit:]

    closed_candles = get_closed_candles
    get_candles = get_closed_candles
    candles = get_closed_candles

    def get_recent_closes(
        self,
        symbol: str,
        limit: int = 20,
    ) -> list[float]:
        candles = self.get_recent_closed_candles(symbol=symbol, limit=limit)
        return [float(candle["close"]) for candle in candles]

    def get_last_closed_candle(self, symbol: str) -> dict[str, Any] | None:
        buffer = self._get_or_create_buffer(symbol)

        if not buffer.closed:
            return None

        return buffer.closed[-1].to_dict()

    last_closed_candle = get_last_closed_candle

    def _get_or_create_buffer(self, symbol: str) -> _SymbolBuffer:
        if symbol not in self._buffers:
            self._buffers[symbol] = _SymbolBuffer(
                symbol=symbol,
                timeframe_ms=self.timeframe_ms,
                min_history_candles=self.min_history_candles,
                max_candles=self.max_candles,
            )

            if symbol not in self.symbols:
                self.symbols.append(symbol)

        return self._buffers[symbol]

    def _resolve_symbol_and_candle(
        self,
        symbol: str | None,
        candle: Any | None,
        kwargs: dict[str, Any],
    ) -> tuple[str, Any]:
        if symbol is None:
            symbol = kwargs.get("symbol")

        if candle is None:
            candle = kwargs.get("candle")

        if candle is None:
            candle = kwargs

        if symbol is None:
            symbol = self._extract_symbol(candle)

        if symbol is None:
            raise ValueError("symbol is required for MarketBufferStore write")

        return str(symbol), candle

    def _resolve_symbol_and_candles(
        self,
        symbol: str | None,
        candles: Any | None,
        kwargs: dict[str, Any],
    ) -> tuple[str, list[Any]]:
        if symbol is None:
            symbol = kwargs.get("symbol")

        if candles is None:
            for key in [
                "candles",
                "closed_candles",
                "rows",
                "ohlcv",
                "ohlcv_rows",
                "data",
                "items",
            ]:
                value = kwargs.get(key)
                if value is not None:
                    candles = value
                    break

        if candles is None:
            candles = kwargs.get("candle")

        if candles is None:
            candles = []

        if isinstance(candles, dict):
            for key in [
                "candles",
                "closed_candles",
                "rows",
                "ohlcv",
                "ohlcv_rows",
                "data",
                "items",
            ]:
                value = candles.get(key)
                if isinstance(value, list):
                    candles = value
                    break

        if isinstance(candles, list):
            rows = list(candles)
        elif isinstance(candles, tuple):
            rows = list(candles)
        else:
            rows = [candles]

        if symbol is None and rows:
            symbol = self._extract_symbol(rows[0])

        if symbol is None:
            raise ValueError("symbol is required for MarketBufferStore batch write")

        return str(symbol), rows

    def _normalize_candle(
        self,
        *,
        symbol: str,
        candle: Any,
        is_final: bool,
        is_synthetic: bool,
        source: str,
    ) -> MarketCandle:
        if isinstance(candle, MarketCandle):
            return MarketCandle(
                symbol=symbol or candle.symbol,
                timestamp_ms=int(candle.timestamp_ms),
                open=float(candle.open),
                high=float(candle.high),
                low=float(candle.low),
                close=float(candle.close),
                volume=float(candle.volume),
                turnover=float(candle.turnover),
                confirm=is_final,
                is_final=is_final,
                is_synthetic=is_synthetic,
                source=source if candle.source == "UNKNOWN" else candle.source,
                raw=candle.raw,
            )

        if isinstance(candle, dict):
            timestamp_ms = self._extract_timestamp_ms(candle)
            open_price = self._extract_float(candle, ["open", "o"])
            high_price = self._extract_float(candle, ["high", "h"])
            low_price = self._extract_float(candle, ["low", "l"])
            close_price = self._extract_float(candle, ["close", "c"])
            volume = self._extract_float(candle, ["volume", "v"], default=0.0)
            turnover = self._extract_float(candle, ["turnover"], default=0.0)

            candle_symbol = candle.get("symbol") or symbol

            return MarketCandle(
                symbol=str(candle_symbol),
                timestamp_ms=timestamp_ms,
                open=open_price,
                high=high_price,
                low=low_price,
                close=close_price,
                volume=volume,
                turnover=turnover,
                confirm=bool(candle.get("confirm", is_final)),
                is_final=bool(candle.get("is_final", is_final)),
                is_synthetic=bool(candle.get("is_synthetic", is_synthetic)),
                source=str(candle.get("source", source)),
                raw=candle,
            )

        if isinstance(candle, (list, tuple)):
            if len(candle) < 5:
                raise ValueError(f"OHLCV candle requires at least 5 items: {candle}")

            timestamp_ms = int(candle[0])
            open_price = float(candle[1])
            high_price = float(candle[2])
            low_price = float(candle[3])
            close_price = float(candle[4])
            volume = float(candle[5]) if len(candle) > 5 and candle[5] is not None else 0.0

            return MarketCandle(
                symbol=symbol,
                timestamp_ms=timestamp_ms,
                open=open_price,
                high=high_price,
                low=low_price,
                close=close_price,
                volume=volume,
                turnover=0.0,
                confirm=is_final,
                is_final=is_final,
                is_synthetic=is_synthetic,
                source=source,
                raw=candle,
            )

        timestamp_ms = int(
            getattr(
                candle,
                "timestamp_ms",
                getattr(
                    candle,
                    "timestamp",
                    getattr(candle, "start", 0),
                ),
            )
        )

        if timestamp_ms <= 0:
            raise ValueError(f"Unable to extract timestamp from candle: {candle}")

        return MarketCandle(
            symbol=symbol,
            timestamp_ms=timestamp_ms,
            open=float(getattr(candle, "open")),
            high=float(getattr(candle, "high")),
            low=float(getattr(candle, "low")),
            close=float(getattr(candle, "close")),
            volume=float(getattr(candle, "volume", 0.0)),
            turnover=float(getattr(candle, "turnover", 0.0)),
            confirm=bool(getattr(candle, "confirm", is_final)),
            is_final=bool(getattr(candle, "is_final", is_final)),
            is_synthetic=bool(getattr(candle, "is_synthetic", is_synthetic)),
            source=str(getattr(candle, "source", source)),
            raw=candle,
        )

    def _build_synthetic_gap_candles(
        self,
        *,
        symbol: str,
        previous: MarketCandle,
        first_missing_ts: int,
        missing_count: int,
    ) -> list[MarketCandle]:
        synthetic: list[MarketCandle] = []

        previous_close = float(previous.close)

        for index in range(missing_count):
            timestamp_ms = first_missing_ts + index * self.timeframe_ms

            synthetic.append(
                MarketCandle(
                    symbol=symbol,
                    timestamp_ms=timestamp_ms,
                    open=previous_close,
                    high=previous_close,
                    low=previous_close,
                    close=previous_close,
                    volume=0.0,
                    turnover=0.0,
                    confirm=True,
                    is_final=True,
                    is_synthetic=True,
                    source="SYNTHETIC_GAP_FILL",
                    raw=None,
                )
            )

        return synthetic

    @staticmethod
    def _find_index(candles: list[MarketCandle], timestamp_ms: int) -> int | None:
        for index, candle in enumerate(candles):
            if candle.timestamp_ms == timestamp_ms:
                return index

        return None

    @staticmethod
    def _clear_unfinalized_if_matches_or_older(
        buffer: _SymbolBuffer,
        timestamp_ms: int,
    ) -> None:
        if buffer.unfinalized is None:
            return

        if buffer.unfinalized.timestamp_ms <= timestamp_ms:
            buffer.unfinalized = None

    @staticmethod
    def _extract_symbol(candle: Any) -> str | None:
        if isinstance(candle, dict):
            value = candle.get("symbol")
            return str(value) if value else None

        value = getattr(candle, "symbol", None)
        return str(value) if value else None

    @staticmethod
    def _extract_timestamp_ms(candle: dict[str, Any]) -> int:
        for key in [
            "timestamp_ms",
            "timestamp",
            "start",
            "time",
            "t",
            "open_time",
            "openTime",
        ]:
            value = candle.get(key)
            if value is not None:
                return int(value)

        raise ValueError(f"Unable to extract timestamp from candle: {candle}")

    @staticmethod
    def _extract_float(
        candle: dict[str, Any],
        keys: list[str],
        default: float | None = None,
    ) -> float:
        for key in keys:
            value = candle.get(key)
            if value is not None:
                return float(value)

        if default is not None:
            return float(default)

        raise ValueError(f"Unable to extract float value for keys={keys} from candle={candle}")

    @staticmethod
    def _timeframe_to_ms(timeframe: str) -> int:
        return timeframe_to_ms(timeframe)