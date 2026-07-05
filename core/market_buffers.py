from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Optional

import numpy as np


DEFAULT_INTERVAL_MS = 60_000


def now_ms() -> int:
    return int(time.time() * 1000)


def to_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except Exception:
        return default


def to_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(float(value))
    except Exception:
        return default


@dataclass(frozen=True)
class MarketCandle:
    symbol: str
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_synthetic: bool = False
    is_final: bool = True
    received_at_ms: int = 0
    source: str = "UNKNOWN"

    @classmethod
    def from_dict(
        cls,
        symbol: str,
        data: dict[str, Any],
        is_synthetic: bool = False,
        is_final: Optional[bool] = None,
        source: str = "DICT",
    ) -> "MarketCandle":
        """
        Поддерживает:
        - Bybit kline dict: start, open, high, low, close, volume, confirm
        - generic dict: timestamp/timestamp_ms/open/high/low/close/volume
        """

        timestamp_ms = to_int(
            data.get("timestamp_ms")
            or data.get("timestamp")
            or data.get("start")
            or data.get("t")
        )

        if is_final is None:
            if "confirm" in data:
                is_final_value = bool(data.get("confirm"))
            elif "is_final" in data:
                is_final_value = bool(data.get("is_final"))
            else:
                is_final_value = True
        else:
            is_final_value = bool(is_final)

        return cls(
            symbol=symbol,
            timestamp_ms=timestamp_ms,
            open=to_float(data.get("open") or data.get("o")),
            high=to_float(data.get("high") or data.get("h")),
            low=to_float(data.get("low") or data.get("l")),
            close=to_float(data.get("close") or data.get("c")),
            volume=to_float(data.get("volume") or data.get("v")),
            is_synthetic=bool(is_synthetic),
            is_final=is_final_value,
            received_at_ms=to_int(data.get("received_at_ms"), now_ms()),
            source=source,
        )


@dataclass(frozen=True)
class BufferWriteResult:
    written: bool
    action: str
    symbol: str
    timestamp_ms: int
    message: str = ""


@dataclass(frozen=True)
class MarketDataSnapshot:
    symbol: str

    open_array: np.ndarray
    high_array: np.ndarray
    low_array: np.ndarray
    close_array: np.ndarray
    volume_array: np.ndarray
    timestamp_array: np.ndarray
    is_synthetic_array: np.ndarray
    is_final_array: np.ndarray

    bid: float
    ask: float
    last: float

    last_update_time: float
    buffer_version: int
    snapshot_created_at: float
    closed_candles_count: int

    is_time_aligned: bool
    is_warmed_up: bool
    can_trade: bool
    synthetic_ratio_lookback: float
    last_candle_is_synthetic: bool
    last_candle_is_final: bool


class SymbolMarketBuffer:
    """
    Thread-safe numpy circular buffer по одному symbol.

    Правила V6:
    - в finalized buffer попадают только закрытые свечи;
    - незакрытая свеча хранится отдельно как current_in_progress_candle;
    - missing candles заполняются synthetic candles;
    - delayed real candle может overwrite synthetic candle с тем же timestamp;
    - читатели получают только immutable snapshot;
    - наружу нельзя отдавать live reference на mutable numpy arrays.
    """

    def __init__(
        self,
        symbol: str,
        buffer_size: int = 300,
        interval_ms: int = DEFAULT_INTERVAL_MS,
        indicator_min_ready_candles: int = 120,
        max_consecutive_synthetic_candles: int = 3,
        max_synthetic_candle_ratio: float = 0.10,
        synthetic_ratio_lookback: int = 60,
        allow_synthetic_overwrite: bool = True,
        synthetic_overwrite_window_seconds: int = 5,
        max_market_data_stale_seconds: int = 5,
    ):
        if buffer_size <= 0:
            raise ValueError("buffer_size must be positive")

        if indicator_min_ready_candles <= 0:
            raise ValueError("indicator_min_ready_candles must be positive")

        self.symbol = symbol
        self.buffer_size = int(buffer_size)
        self.interval_ms = int(interval_ms)
        self.indicator_min_ready_candles = int(indicator_min_ready_candles)
        self.max_consecutive_synthetic_candles = int(max_consecutive_synthetic_candles)
        self.max_synthetic_candle_ratio = float(max_synthetic_candle_ratio)
        self.synthetic_ratio_lookback = int(synthetic_ratio_lookback)
        self.allow_synthetic_overwrite = bool(allow_synthetic_overwrite)
        self.synthetic_overwrite_window_seconds = int(synthetic_overwrite_window_seconds)
        self.max_market_data_stale_seconds = int(max_market_data_stale_seconds)

        self._lock = threading.RLock()

        self.open_array = np.full(self.buffer_size, np.nan, dtype=np.float64)
        self.high_array = np.full(self.buffer_size, np.nan, dtype=np.float64)
        self.low_array = np.full(self.buffer_size, np.nan, dtype=np.float64)
        self.close_array = np.full(self.buffer_size, np.nan, dtype=np.float64)
        self.volume_array = np.full(self.buffer_size, np.nan, dtype=np.float64)
        self.timestamp_array = np.full(self.buffer_size, -1, dtype=np.int64)
        self.is_synthetic_array = np.full(self.buffer_size, False, dtype=np.bool_)
        self.is_final_array = np.full(self.buffer_size, False, dtype=np.bool_)

        self.write_index = 0
        self.count = 0
        self.buffer_version = 0

        self.bid = 0.0
        self.ask = 0.0
        self.last = 0.0

        self.last_update_time = 0.0
        self.current_in_progress_candle: Optional[MarketCandle] = None
        self.consecutive_synthetic_count = 0

    def update_ticker(
        self,
        bid: float | None = None,
        ask: float | None = None,
        last: float | None = None,
    ):
        with self._lock:
            if bid is not None:
                self.bid = float(bid)

            if ask is not None:
                self.ask = float(ask)

            if last is not None:
                self.last = float(last)

            self.last_update_time = time.time()
            self.buffer_version += 1

    def append_or_update_candle(
        self,
        candle: MarketCandle | dict[str, Any],
    ) -> BufferWriteResult:
        if isinstance(candle, dict):
            normalized = MarketCandle.from_dict(
                symbol=self.symbol,
                data=candle,
                source="DICT",
            )
        else:
            normalized = candle

        if normalized.symbol != self.symbol:
            return BufferWriteResult(
                written=False,
                action="SYMBOL_MISMATCH",
                symbol=self.symbol,
                timestamp_ms=normalized.timestamp_ms,
                message=f"candle symbol={normalized.symbol}",
            )

        if normalized.timestamp_ms <= 0:
            return BufferWriteResult(
                written=False,
                action="INVALID_TIMESTAMP",
                symbol=self.symbol,
                timestamp_ms=normalized.timestamp_ms,
            )

        if not normalized.is_final:
            with self._lock:
                self.current_in_progress_candle = normalized
                self.last_update_time = time.time()
                self.buffer_version += 1

            return BufferWriteResult(
                written=False,
                action="UNFINALIZED_CANDLE_STORED",
                symbol=self.symbol,
                timestamp_ms=normalized.timestamp_ms,
                message="not inserted into finalized buffer",
            )

        with self._lock:
            existing_index = self._find_timestamp_index_unlocked(
                normalized.timestamp_ms
            )

            if existing_index is not None:
                return self._handle_existing_timestamp_unlocked(
                    index=existing_index,
                    candle=normalized,
                )

            if self.count == 0:
                self._append_candle_unlocked(normalized)
                return BufferWriteResult(
                    written=True,
                    action="REAL_CANDLE_APPENDED",
                    symbol=self.symbol,
                    timestamp_ms=normalized.timestamp_ms,
                )

            last_timestamp = self._last_timestamp_unlocked()
            expected_next_timestamp = last_timestamp + self.interval_ms

            if normalized.timestamp_ms == expected_next_timestamp:
                self._append_candle_unlocked(normalized)
                return BufferWriteResult(
                    written=True,
                    action="REAL_CANDLE_APPENDED",
                    symbol=self.symbol,
                    timestamp_ms=normalized.timestamp_ms,
                )

            if normalized.timestamp_ms > expected_next_timestamp:
                missing_count = self._fill_missing_candles_until_unlocked(
                    target_timestamp_ms=normalized.timestamp_ms,
                )

                self._append_candle_unlocked(normalized)

                return BufferWriteResult(
                    written=True,
                    action="GAP_FILLED_AND_REAL_CANDLE_APPENDED",
                    symbol=self.symbol,
                    timestamp_ms=normalized.timestamp_ms,
                    message=f"missing_count={missing_count}",
                )

            return BufferWriteResult(
                written=False,
                action="LATE_REAL_CANDLE_IGNORED",
                symbol=self.symbol,
                timestamp_ms=normalized.timestamp_ms,
                message=(
                    f"last_timestamp={last_timestamp}; "
                    f"expected_next={expected_next_timestamp}"
                ),
            )

    def append_real_candle(
        self,
        candle: MarketCandle | dict[str, Any],
    ) -> BufferWriteResult:
        if isinstance(candle, dict):
            normalized = MarketCandle.from_dict(
                symbol=self.symbol,
                data=candle,
                is_synthetic=False,
                source="REAL",
            )
        else:
            normalized = MarketCandle(
                symbol=candle.symbol,
                timestamp_ms=candle.timestamp_ms,
                open=candle.open,
                high=candle.high,
                low=candle.low,
                close=candle.close,
                volume=candle.volume,
                is_synthetic=False,
                is_final=candle.is_final,
                received_at_ms=candle.received_at_ms or now_ms(),
                source=candle.source or "REAL",
            )

        return self.append_or_update_candle(normalized)

    def append_synthetic_candle(
        self,
        timestamp_ms: int,
    ) -> BufferWriteResult:
        with self._lock:
            if self.count == 0:
                return BufferWriteResult(
                    written=False,
                    action="SYNTHETIC_REJECTED_NO_PREVIOUS_CLOSE",
                    symbol=self.symbol,
                    timestamp_ms=timestamp_ms,
                )

            if self._find_timestamp_index_unlocked(timestamp_ms) is not None:
                return BufferWriteResult(
                    written=False,
                    action="SYNTHETIC_REJECTED_DUPLICATE_TIMESTAMP",
                    symbol=self.symbol,
                    timestamp_ms=timestamp_ms,
                )

            previous_close = self._last_close_unlocked()

            candle = MarketCandle(
                symbol=self.symbol,
                timestamp_ms=timestamp_ms,
                open=previous_close,
                high=previous_close,
                low=previous_close,
                close=previous_close,
                volume=0.0,
                is_synthetic=True,
                is_final=True,
                received_at_ms=now_ms(),
                source="SYNTHETIC",
            )

            self._append_candle_unlocked(candle)

            return BufferWriteResult(
                written=True,
                action="SYNTHETIC_CANDLE_INSERTED",
                symbol=self.symbol,
                timestamp_ms=timestamp_ms,
            )

    def fill_missing_candles_until(
        self,
        target_timestamp_ms: int,
    ) -> int:
        with self._lock:
            return self._fill_missing_candles_until_unlocked(
                target_timestamp_ms=target_timestamp_ms,
            )

    def find_timestamp_index(self, timestamp_ms: int) -> int | None:
        with self._lock:
            return self._find_timestamp_index_unlocked(timestamp_ms)

    def overwrite_synthetic_candle(
        self,
        timestamp_ms: int,
        real_candle: MarketCandle | dict[str, Any],
    ) -> BufferWriteResult:
        if isinstance(real_candle, dict):
            normalized = MarketCandle.from_dict(
                symbol=self.symbol,
                data=real_candle,
                is_synthetic=False,
                is_final=True,
                source="REAL_OVERWRITE",
            )
        else:
            normalized = MarketCandle(
                symbol=real_candle.symbol,
                timestamp_ms=real_candle.timestamp_ms,
                open=real_candle.open,
                high=real_candle.high,
                low=real_candle.low,
                close=real_candle.close,
                volume=real_candle.volume,
                is_synthetic=False,
                is_final=True,
                received_at_ms=real_candle.received_at_ms or now_ms(),
                source=real_candle.source or "REAL_OVERWRITE",
            )

        with self._lock:
            index = self._find_timestamp_index_unlocked(timestamp_ms)

            if index is None:
                return BufferWriteResult(
                    written=False,
                    action="SYNTHETIC_OVERWRITE_REJECTED_NOT_FOUND",
                    symbol=self.symbol,
                    timestamp_ms=timestamp_ms,
                )

            return self._overwrite_synthetic_unlocked(
                index=index,
                candle=normalized,
            )

    def is_timestamp_in_buffer(self, timestamp_ms: int) -> bool:
        return self.find_timestamp_index(timestamp_ms) is not None

    def recalculate_synthetic_state(self):
        with self._lock:
            self._recalculate_synthetic_state_unlocked()

    def is_time_aligned(self) -> bool:
        with self._lock:
            return self._is_time_aligned_unlocked()

    def is_warmed_up(self) -> bool:
        with self._lock:
            return self._is_warmed_up_unlocked()

    def synthetic_ratio(self, lookback: Optional[int] = None) -> float:
        with self._lock:
            return self._synthetic_ratio_unlocked(
                lookback=lookback or self.synthetic_ratio_lookback,
            )

    def last_candle_is_synthetic(self) -> bool:
        with self._lock:
            index = self._last_index_unlocked()

            if index is None:
                return False

            return bool(self.is_synthetic_array[index])

    def last_candle_is_final(self) -> bool:
        with self._lock:
            index = self._last_index_unlocked()

            if index is None:
                return False

            return bool(self.is_final_array[index])

    def can_trade_symbol(self) -> bool:
        with self._lock:
            return self._can_trade_symbol_unlocked()

    def get_snapshot(self) -> MarketDataSnapshot:
        with self._lock:
            indices = self._ordered_indices_unlocked()

            if indices:
                open_copy = self.open_array[indices].copy()
                high_copy = self.high_array[indices].copy()
                low_copy = self.low_array[indices].copy()
                close_copy = self.close_array[indices].copy()
                volume_copy = self.volume_array[indices].copy()
                timestamp_copy = self.timestamp_array[indices].copy()
                synthetic_copy = self.is_synthetic_array[indices].copy()
                final_copy = self.is_final_array[indices].copy()
            else:
                open_copy = np.array([], dtype=np.float64)
                high_copy = np.array([], dtype=np.float64)
                low_copy = np.array([], dtype=np.float64)
                close_copy = np.array([], dtype=np.float64)
                volume_copy = np.array([], dtype=np.float64)
                timestamp_copy = np.array([], dtype=np.int64)
                synthetic_copy = np.array([], dtype=np.bool_)
                final_copy = np.array([], dtype=np.bool_)

            return MarketDataSnapshot(
                symbol=self.symbol,
                open_array=open_copy,
                high_array=high_copy,
                low_array=low_copy,
                close_array=close_copy,
                volume_array=volume_copy,
                timestamp_array=timestamp_copy,
                is_synthetic_array=synthetic_copy,
                is_final_array=final_copy,
                bid=self.bid,
                ask=self.ask,
                last=self.last,
                last_update_time=self.last_update_time,
                buffer_version=self.buffer_version,
                snapshot_created_at=time.time(),
                closed_candles_count=self.count,
                is_time_aligned=self._is_time_aligned_unlocked(),
                is_warmed_up=self._is_warmed_up_unlocked(),
                can_trade=self._can_trade_symbol_unlocked(),
                synthetic_ratio_lookback=self._synthetic_ratio_unlocked(
                    self.synthetic_ratio_lookback
                ),
                last_candle_is_synthetic=self._last_candle_is_synthetic_unlocked(),
                last_candle_is_final=self._last_candle_is_final_unlocked(),
            )

    def describe(self) -> dict[str, Any]:
        snapshot = self.get_snapshot()

        return {
            "symbol": self.symbol,
            "count": snapshot.closed_candles_count,
            "buffer_version": snapshot.buffer_version,
            "is_time_aligned": snapshot.is_time_aligned,
            "is_warmed_up": snapshot.is_warmed_up,
            "can_trade": snapshot.can_trade,
            "synthetic_ratio": snapshot.synthetic_ratio_lookback,
            "last_candle_is_synthetic": snapshot.last_candle_is_synthetic,
            "last_candle_is_final": snapshot.last_candle_is_final,
            "last_timestamp_ms": int(snapshot.timestamp_array[-1])
            if snapshot.timestamp_array.size
            else None,
        }

    def _handle_existing_timestamp_unlocked(
        self,
        index: int,
        candle: MarketCandle,
    ) -> BufferWriteResult:
        existing_is_synthetic = bool(self.is_synthetic_array[index])
        existing_is_final = bool(self.is_final_array[index])

        if existing_is_synthetic and not candle.is_synthetic:
            return self._overwrite_synthetic_unlocked(
                index=index,
                candle=candle,
            )

        if existing_is_final and not existing_is_synthetic:
            return BufferWriteResult(
                written=False,
                action="DUPLICATE_REAL_CANDLE_IGNORED",
                symbol=self.symbol,
                timestamp_ms=candle.timestamp_ms,
                message="existing candle is already real/final",
            )

        return BufferWriteResult(
            written=False,
            action="DUPLICATE_CANDLE_IGNORED",
            symbol=self.symbol,
            timestamp_ms=candle.timestamp_ms,
        )

    def _overwrite_synthetic_unlocked(
        self,
        index: int,
        candle: MarketCandle,
    ) -> BufferWriteResult:
        if not self.allow_synthetic_overwrite:
            return BufferWriteResult(
                written=False,
                action="SYNTHETIC_OVERWRITE_DISABLED",
                symbol=self.symbol,
                timestamp_ms=candle.timestamp_ms,
            )

        if not bool(self.is_synthetic_array[index]):
            return BufferWriteResult(
                written=False,
                action="SYNTHETIC_OVERWRITE_REJECTED_EXISTING_NOT_SYNTHETIC",
                symbol=self.symbol,
                timestamp_ms=candle.timestamp_ms,
            )

        if not candle.is_final:
            return BufferWriteResult(
                written=False,
                action="SYNTHETIC_OVERWRITE_REJECTED_REAL_NOT_FINAL",
                symbol=self.symbol,
                timestamp_ms=candle.timestamp_ms,
            )

        expected_close_time_ms = candle.timestamp_ms + self.interval_ms
        received_at_ms = candle.received_at_ms or now_ms()
        max_allowed_delay_ms = self.synthetic_overwrite_window_seconds * 1000

        if received_at_ms - expected_close_time_ms > max_allowed_delay_ms:
            return BufferWriteResult(
                written=False,
                action="LATE_REAL_CANDLE_IGNORED_OUTSIDE_OVERWRITE_WINDOW",
                symbol=self.symbol,
                timestamp_ms=candle.timestamp_ms,
                message=(
                    f"received_at_ms={received_at_ms}; "
                    f"expected_close_time_ms={expected_close_time_ms}; "
                    f"window_ms={max_allowed_delay_ms}"
                ),
            )

        self._write_at_index_unlocked(index=index, candle=candle)
        self.last_update_time = time.time()
        self.buffer_version += 1
        self._recalculate_synthetic_state_unlocked()

        return BufferWriteResult(
            written=True,
            action="SYNTHETIC_CANDLE_OVERWRITTEN",
            symbol=self.symbol,
            timestamp_ms=candle.timestamp_ms,
        )

    def _append_candle_unlocked(self, candle: MarketCandle):
        self._write_at_index_unlocked(self.write_index, candle)

        self.write_index = (self.write_index + 1) % self.buffer_size
        self.count = min(self.count + 1, self.buffer_size)

        self.last_update_time = time.time()
        self.buffer_version += 1

        if candle.is_synthetic:
            self.consecutive_synthetic_count += 1
        else:
            self.consecutive_synthetic_count = 0

    def _write_at_index_unlocked(self, index: int, candle: MarketCandle):
        self.open_array[index] = float(candle.open)
        self.high_array[index] = float(candle.high)
        self.low_array[index] = float(candle.low)
        self.close_array[index] = float(candle.close)
        self.volume_array[index] = float(candle.volume)
        self.timestamp_array[index] = int(candle.timestamp_ms)
        self.is_synthetic_array[index] = bool(candle.is_synthetic)
        self.is_final_array[index] = bool(candle.is_final)

    def _fill_missing_candles_until_unlocked(
        self,
        target_timestamp_ms: int,
    ) -> int:
        if self.count == 0:
            return 0

        missing_count = 0

        last_timestamp = self._last_timestamp_unlocked()
        next_timestamp = last_timestamp + self.interval_ms

        while next_timestamp < target_timestamp_ms:
            previous_close = self._last_close_unlocked()

            synthetic_candle = MarketCandle(
                symbol=self.symbol,
                timestamp_ms=next_timestamp,
                open=previous_close,
                high=previous_close,
                low=previous_close,
                close=previous_close,
                volume=0.0,
                is_synthetic=True,
                is_final=True,
                received_at_ms=now_ms(),
                source="SYNTHETIC_GAP_FILL",
            )

            self._append_candle_unlocked(synthetic_candle)

            missing_count += 1
            next_timestamp += self.interval_ms

        return missing_count

    def _find_timestamp_index_unlocked(
        self,
        timestamp_ms: int,
    ) -> int | None:
        for index in self._ordered_indices_unlocked():
            if int(self.timestamp_array[index]) == int(timestamp_ms):
                return index

        return None

    def _ordered_indices_unlocked(self) -> list[int]:
        if self.count <= 0:
            return []

        oldest_index = (self.write_index - self.count) % self.buffer_size

        return [
            (oldest_index + offset) % self.buffer_size
            for offset in range(self.count)
        ]

    def _last_index_unlocked(self) -> int | None:
        if self.count <= 0:
            return None

        return (self.write_index - 1) % self.buffer_size

    def _last_timestamp_unlocked(self) -> int:
        index = self._last_index_unlocked()

        if index is None:
            return -1

        return int(self.timestamp_array[index])

    def _last_close_unlocked(self) -> float:
        index = self._last_index_unlocked()

        if index is None:
            return 0.0

        return float(self.close_array[index])

    def _is_time_aligned_unlocked(self) -> bool:
        indices = self._ordered_indices_unlocked()

        if len(indices) <= 1:
            return True

        previous_timestamp = int(self.timestamp_array[indices[0]])

        for index in indices[1:]:
            current_timestamp = int(self.timestamp_array[index])

            if current_timestamp - previous_timestamp != self.interval_ms:
                return False

            previous_timestamp = current_timestamp

        return True

    def _synthetic_ratio_unlocked(self, lookback: int) -> float:
        indices = self._ordered_indices_unlocked()

        if not indices:
            return 0.0

        selected_indices = indices[-max(1, int(lookback)):]

        if not selected_indices:
            return 0.0

        synthetic_count = sum(
            1 for index in selected_indices
            if bool(self.is_synthetic_array[index])
        )

        return synthetic_count / len(selected_indices)

    def _last_candle_is_synthetic_unlocked(self) -> bool:
        index = self._last_index_unlocked()

        if index is None:
            return False

        return bool(self.is_synthetic_array[index])

    def _last_candle_is_final_unlocked(self) -> bool:
        index = self._last_index_unlocked()

        if index is None:
            return False

        return bool(self.is_final_array[index])

    def _is_stale_unlocked(self) -> bool:
        if self.last_update_time <= 0:
            return True

        return (time.time() - self.last_update_time) > self.max_market_data_stale_seconds

    def _is_warmed_up_unlocked(self) -> bool:
        if self.count < self.indicator_min_ready_candles:
            return False

        if not self._is_time_aligned_unlocked():
            return False

        if not self._last_candle_is_final_unlocked():
            return False

        if self._last_candle_is_synthetic_unlocked():
            return False

        if self.consecutive_synthetic_count > self.max_consecutive_synthetic_candles:
            return False

        if self._synthetic_ratio_unlocked(
            self.synthetic_ratio_lookback
        ) > self.max_synthetic_candle_ratio:
            return False

        return True

    def _can_trade_symbol_unlocked(self) -> bool:
        if not self._is_warmed_up_unlocked():
            return False

        if self._is_stale_unlocked():
            return False

        return True

    def _recalculate_synthetic_state_unlocked(self):
        indices = self._ordered_indices_unlocked()

        consecutive = 0

        for index in reversed(indices):
            if bool(self.is_synthetic_array[index]):
                consecutive += 1
            else:
                break

        self.consecutive_synthetic_count = consecutive
        self.buffer_version += 1


class MarketBufferStore:
    """
    Хранилище buffers по нескольким symbols.
    """

    def __init__(
        self,
        symbols: list[str],
        buffer_size: int = 300,
        interval_ms: int = DEFAULT_INTERVAL_MS,
        indicator_min_ready_candles: int = 120,
        max_consecutive_synthetic_candles: int = 3,
        max_synthetic_candle_ratio: float = 0.10,
        synthetic_ratio_lookback: int = 60,
        allow_synthetic_overwrite: bool = True,
        synthetic_overwrite_window_seconds: int = 5,
        max_market_data_stale_seconds: int = 5,
    ):
        self._lock = threading.RLock()

        self.symbols = list(dict.fromkeys(symbols))
        self.buffer_size = buffer_size
        self.interval_ms = interval_ms
        self.indicator_min_ready_candles = indicator_min_ready_candles
        self.max_consecutive_synthetic_candles = max_consecutive_synthetic_candles
        self.max_synthetic_candle_ratio = max_synthetic_candle_ratio
        self.synthetic_ratio_lookback = synthetic_ratio_lookback
        self.allow_synthetic_overwrite = allow_synthetic_overwrite
        self.synthetic_overwrite_window_seconds = synthetic_overwrite_window_seconds
        self.max_market_data_stale_seconds = max_market_data_stale_seconds

        self.buffers: dict[str, SymbolMarketBuffer] = {}

        for symbol in self.symbols:
            self.buffers[symbol] = self._create_buffer(symbol)

    def ensure_symbol(self, symbol: str) -> SymbolMarketBuffer:
        with self._lock:
            if symbol not in self.buffers:
                self.symbols.append(symbol)
                self.buffers[symbol] = self._create_buffer(symbol)

            return self.buffers[symbol]

    def get_buffer(self, symbol: str) -> SymbolMarketBuffer:
        return self.ensure_symbol(symbol)

    def append_or_update_candle(
        self,
        symbol: str,
        candle: MarketCandle | dict[str, Any],
    ) -> BufferWriteResult:
        return self.ensure_symbol(symbol).append_or_update_candle(candle)

    def append_real_candle(
        self,
        symbol: str,
        candle: MarketCandle | dict[str, Any],
    ) -> BufferWriteResult:
        return self.ensure_symbol(symbol).append_real_candle(candle)

    def append_synthetic_candle(
        self,
        symbol: str,
        timestamp_ms: int,
    ) -> BufferWriteResult:
        return self.ensure_symbol(symbol).append_synthetic_candle(timestamp_ms)

    def update_ticker(
        self,
        symbol: str,
        bid: float | None = None,
        ask: float | None = None,
        last: float | None = None,
    ):
        self.ensure_symbol(symbol).update_ticker(
            bid=bid,
            ask=ask,
            last=last,
        )

    def get_snapshot(self, symbol: str) -> MarketDataSnapshot:
        return self.ensure_symbol(symbol).get_snapshot()

    def can_trade_symbol(self, symbol: str) -> bool:
        return self.ensure_symbol(symbol).can_trade_symbol()

    def describe_symbol(self, symbol: str) -> dict[str, Any]:
        return self.ensure_symbol(symbol).describe()

    def describe_all(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            symbols = list(self.symbols)

        return {
            symbol: self.describe_symbol(symbol)
            for symbol in symbols
        }

    def _create_buffer(self, symbol: str) -> SymbolMarketBuffer:
        return SymbolMarketBuffer(
            symbol=symbol,
            buffer_size=self.buffer_size,
            interval_ms=self.interval_ms,
            indicator_min_ready_candles=self.indicator_min_ready_candles,
            max_consecutive_synthetic_candles=self.max_consecutive_synthetic_candles,
            max_synthetic_candle_ratio=self.max_synthetic_candle_ratio,
            synthetic_ratio_lookback=self.synthetic_ratio_lookback,
            allow_synthetic_overwrite=self.allow_synthetic_overwrite,
            synthetic_overwrite_window_seconds=self.synthetic_overwrite_window_seconds,
            max_market_data_stale_seconds=self.max_market_data_stale_seconds,
        )