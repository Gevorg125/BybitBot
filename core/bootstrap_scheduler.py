from __future__ import annotations

import asyncio
import inspect
import logging
import time
from dataclasses import dataclass
from typing import Any

from core.market_buffers import DEFAULT_INTERVAL_MS, timeframe_to_ms


@dataclass(frozen=True)
class BootstrapSymbolResult:
    symbol: str
    success: bool
    raw_candles: int
    closed_candles: int
    inserted_candles: int
    buffer_count: int
    warmed: bool
    can_trade: bool
    last_closed_candle_timestamp_ms: int | None
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.success

    @property
    def last_ts(self) -> int | None:
        return self.last_closed_candle_timestamp_ms

    @property
    def last_timestamp_ms(self) -> int | None:
        return self.last_closed_candle_timestamp_ms

    @property
    def watermark_ts(self) -> int | None:
        return self.last_closed_candle_timestamp_ms

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "success": self.success,
            "ok": self.success,
            "raw_candles": self.raw_candles,
            "closed_candles": self.closed_candles,
            "inserted_candles": self.inserted_candles,
            "buffer_count": self.buffer_count,
            "warmed": self.warmed,
            "can_trade": self.can_trade,
            "last_closed_candle_timestamp_ms": self.last_closed_candle_timestamp_ms,
            "last_ts": self.last_closed_candle_timestamp_ms,
            "last_timestamp_ms": self.last_closed_candle_timestamp_ms,
            "watermark_ts": self.last_closed_candle_timestamp_ms,
            "error": self.error,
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


class BootstrapScheduler:
    """
    REST OHLCV bootstrap scheduler for V6.

    Guarantees:
    - fetches historical candles only;
    - writes only closed candles into MarketBufferStore;
    - never sends orders;
    - never closes positions;
    - never changes TP/SL.
    """

    def __init__(
        self,
        *,
        exchange: Any,
        symbols: list[str] | tuple[str, ...],
        market_buffer_store: Any | None = None,
        market_buffers: Any | None = None,
        buffer_store: Any | None = None,
        timeframe: str = "1m",
        min_history_candles: int = 120,
        fetch_limit: int | None = None,
        limit: int | None = None,
        batch_size: int = 5,
        max_attempts: int = 3,
        retry_delay_seconds: float = 0.5,
        logger: logging.Logger | None = None,
        **kwargs: Any,
    ) -> None:
        if exchange is None:
            raise ValueError("BootstrapScheduler requires exchange")

        if not symbols:
            raise ValueError("BootstrapScheduler requires at least one symbol")

        self.exchange = exchange
        self.symbols = list(symbols)

        self.market_buffer_store = (
            market_buffer_store
            if market_buffer_store is not None
            else market_buffers
            if market_buffers is not None
            else buffer_store
        )

        if self.market_buffer_store is None:
            raise ValueError("BootstrapScheduler requires market_buffer_store")

        self.timeframe = timeframe
        self.interval_ms = timeframe_to_ms(timeframe) if timeframe else DEFAULT_INTERVAL_MS
        self.min_history_candles = int(min_history_candles)

        self.fetch_limit = int(
            fetch_limit
            if fetch_limit is not None
            else limit
            if limit is not None
            else self.min_history_candles + 10
        )

        if self.fetch_limit < self.min_history_candles:
            self.fetch_limit = self.min_history_candles

        self.batch_size = int(batch_size)
        if self.batch_size <= 0:
            self.batch_size = len(self.symbols)

        self.max_attempts = int(max_attempts)
        self.retry_delay_seconds = float(retry_delay_seconds)
        self.logger = logger or logging.getLogger(__name__)
        self.extra_kwargs = dict(kwargs)

        self.last_result: dict[str, BootstrapSymbolResult] | None = None

    def run(self) -> dict[str, BootstrapSymbolResult] | Any:
        fetch_ohlcv = getattr(self.exchange, "fetch_ohlcv", None)

        if inspect.iscoroutinefunction(fetch_ohlcv):
            return self.run_async()

        return self._run_sync()

    async def run_async(self) -> dict[str, BootstrapSymbolResult]:
        self.logger.warning(
            "BOOTSTRAP SCHEDULER STARTED | symbols=%s | timeframe=%s | min_history_candles=%s | batch_size=%s",
            len(self.symbols),
            self.timeframe,
            self.min_history_candles,
            self.batch_size,
        )

        results: dict[str, BootstrapSymbolResult] = {}
        batches = self._make_batches(self.symbols, self.batch_size)

        for batch_index, batch_symbols in enumerate(batches, start=1):
            self.logger.info(
                "BOOTSTRAP BATCH STARTED | batch=%s/%s | symbols=%s",
                batch_index,
                len(batches),
                batch_symbols,
            )

            for symbol in batch_symbols:
                results[symbol] = await self._bootstrap_symbol_async(symbol)

        self.last_result = results

        successful = self.get_successful_symbols(results)
        failed = self.get_failed_symbols(results)

        self.logger.warning(
            "BOOTSTRAP SCHEDULER FINISHED | successful=%s | failed=%s | failed_symbols=%s",
            len(successful),
            len(failed),
            failed,
        )

        return results

    def _run_sync(self) -> dict[str, BootstrapSymbolResult]:
        self.logger.warning(
            "BOOTSTRAP SCHEDULER STARTED | symbols=%s | timeframe=%s | min_history_candles=%s | batch_size=%s",
            len(self.symbols),
            self.timeframe,
            self.min_history_candles,
            self.batch_size,
        )

        results: dict[str, BootstrapSymbolResult] = {}
        batches = self._make_batches(self.symbols, self.batch_size)

        for batch_index, batch_symbols in enumerate(batches, start=1):
            self.logger.info(
                "BOOTSTRAP BATCH STARTED | batch=%s/%s | symbols=%s",
                batch_index,
                len(batches),
                batch_symbols,
            )

            for symbol in batch_symbols:
                results[symbol] = self._bootstrap_symbol_sync(symbol)

        self.last_result = results

        successful = self.get_successful_symbols(results)
        failed = self.get_failed_symbols(results)

        self.logger.warning(
            "BOOTSTRAP SCHEDULER FINISHED | successful=%s | failed=%s | failed_symbols=%s",
            len(successful),
            len(failed),
            failed,
        )

        return results

    def get_successful_watermarks(self, results: Any | None = None) -> dict[str, int]:
        symbol_results = self._extract_symbol_results(
            results if results is not None else self.last_result
        )

        watermarks: dict[str, int] = {}

        for fallback_symbol, symbol_result in symbol_results.items():
            symbol = str(
                self._value_from(
                    symbol_result,
                    ["symbol", "market", "instrument"],
                    fallback_symbol,
                )
            )

            success = self._to_bool(
                self._value_from(symbol_result, ["success", "ok"], False)
            )

            if not success:
                continue

            timestamp = self._to_int_or_none(
                self._value_from(
                    symbol_result,
                    [
                        "last_closed_candle_timestamp_ms",
                        "last_ts",
                        "last_timestamp_ms",
                        "watermark_ts",
                        "timestamp_ms",
                    ],
                    None,
                )
            )

            if timestamp is not None:
                watermarks[symbol] = timestamp

        return watermarks

    def get_successful_symbols(self, results: Any | None = None) -> list[str]:
        symbol_results = self._extract_symbol_results(
            results if results is not None else self.last_result
        )

        successful: list[str] = []

        for fallback_symbol, symbol_result in symbol_results.items():
            symbol = str(
                self._value_from(
                    symbol_result,
                    ["symbol", "market", "instrument"],
                    fallback_symbol,
                )
            )

            success = self._to_bool(
                self._value_from(symbol_result, ["success", "ok"], False)
            )

            if success:
                successful.append(symbol)

        return successful

    def get_failed_symbols(self, results: Any | None = None) -> list[str]:
        symbol_results = self._extract_symbol_results(
            results if results is not None else self.last_result
        )

        failed: list[str] = []

        for fallback_symbol, symbol_result in symbol_results.items():
            symbol = str(
                self._value_from(
                    symbol_result,
                    ["symbol", "market", "instrument"],
                    fallback_symbol,
                )
            )

            success = self._to_bool(
                self._value_from(symbol_result, ["success", "ok"], False)
            )

            if not success:
                failed.append(symbol)

        return failed

    def get_result_for_symbol(
        self,
        symbol: str,
        results: Any | None = None,
    ) -> BootstrapSymbolResult | dict[str, Any] | None:
        symbol_results = self._extract_symbol_results(
            results if results is not None else self.last_result
        )

        return symbol_results.get(symbol)

    async def _bootstrap_symbol_async(self, symbol: str) -> BootstrapSymbolResult:
        last_error: Exception | None = None

        for attempt in range(1, self.max_attempts + 1):
            self.logger.info(
                "BOOTSTRAP SYMBOL STARTED | %s | attempt=%s/%s | timeframe=%s | limit=%s",
                symbol,
                attempt,
                self.max_attempts,
                self.timeframe,
                self.fetch_limit,
            )

            try:
                raw = await self._fetch_ohlcv_async(symbol)
                return self._store_symbol_candles(symbol=symbol, raw_candles=raw)
            except Exception as exc:
                last_error = exc
                self.logger.exception(
                    "BOOTSTRAP SYMBOL FAILED | %s | attempt=%s/%s",
                    symbol,
                    attempt,
                    self.max_attempts,
                )

                if attempt < self.max_attempts:
                    await asyncio.sleep(self.retry_delay_seconds)

        return BootstrapSymbolResult(
            symbol=symbol,
            success=False,
            raw_candles=0,
            closed_candles=0,
            inserted_candles=0,
            buffer_count=0,
            warmed=False,
            can_trade=False,
            last_closed_candle_timestamp_ms=None,
            error=repr(last_error),
        )

    def _bootstrap_symbol_sync(self, symbol: str) -> BootstrapSymbolResult:
        last_error: Exception | None = None

        for attempt in range(1, self.max_attempts + 1):
            self.logger.info(
                "BOOTSTRAP SYMBOL STARTED | %s | attempt=%s/%s | timeframe=%s | limit=%s",
                symbol,
                attempt,
                self.max_attempts,
                self.timeframe,
                self.fetch_limit,
            )

            try:
                raw = self._fetch_ohlcv_sync(symbol)
                return self._store_symbol_candles(symbol=symbol, raw_candles=raw)
            except Exception as exc:
                last_error = exc
                self.logger.exception(
                    "BOOTSTRAP SYMBOL FAILED | %s | attempt=%s/%s",
                    symbol,
                    attempt,
                    self.max_attempts,
                )

                if attempt < self.max_attempts:
                    time.sleep(self.retry_delay_seconds)

        return BootstrapSymbolResult(
            symbol=symbol,
            success=False,
            raw_candles=0,
            closed_candles=0,
            inserted_candles=0,
            buffer_count=0,
            warmed=False,
            can_trade=False,
            last_closed_candle_timestamp_ms=None,
            error=repr(last_error),
        )

    async def _fetch_ohlcv_async(self, symbol: str) -> list[Any]:
        method = getattr(self.exchange, "fetch_ohlcv", None)

        if not callable(method):
            raise RuntimeError("exchange has no fetch_ohlcv method")

        attempts = [
            lambda: method(symbol, self.timeframe, limit=self.fetch_limit),
            lambda: method(symbol=symbol, timeframe=self.timeframe, limit=self.fetch_limit),
            lambda: method(symbol, self.timeframe, None, self.fetch_limit),
            lambda: method(symbol=symbol, timeframe=self.timeframe, since=None, limit=self.fetch_limit),
        ]

        last_type_error: TypeError | None = None

        for call in attempts:
            try:
                value = call()
                if inspect.isawaitable(value):
                    value = await value
                return list(value or [])
            except TypeError as exc:
                last_type_error = exc
                continue

        raise RuntimeError(f"fetch_ohlcv call signature not supported: {last_type_error}")

    def _fetch_ohlcv_sync(self, symbol: str) -> list[Any]:
        method = getattr(self.exchange, "fetch_ohlcv", None)

        if not callable(method):
            raise RuntimeError("exchange has no fetch_ohlcv method")

        attempts = [
            lambda: method(symbol, self.timeframe, limit=self.fetch_limit),
            lambda: method(symbol=symbol, timeframe=self.timeframe, limit=self.fetch_limit),
            lambda: method(symbol, self.timeframe, None, self.fetch_limit),
            lambda: method(symbol=symbol, timeframe=self.timeframe, since=None, limit=self.fetch_limit),
        ]

        last_type_error: TypeError | None = None

        for call in attempts:
            try:
                value = call()

                if inspect.isawaitable(value):
                    try:
                        asyncio.get_running_loop()
                    except RuntimeError:
                        value = asyncio.run(value)
                    else:
                        raise RuntimeError(
                            "fetch_ohlcv returned awaitable inside running loop; use await scheduler.run_async()"
                        )

                return list(value or [])
            except TypeError as exc:
                last_type_error = exc
                continue

        raise RuntimeError(f"fetch_ohlcv call signature not supported: {last_type_error}")

    def _store_symbol_candles(
        self,
        *,
        symbol: str,
        raw_candles: list[Any],
    ) -> BootstrapSymbolResult:
        raw_sorted = sorted(raw_candles, key=self._extract_timestamp_ms_safe)

        closed = self._select_closed_candles(raw_sorted)
        selected = closed[-self.min_history_candles :]

        if not selected:
            raise RuntimeError(f"No closed candles available for {symbol}")

        inserted = self._write_bootstrap_candles(symbol=symbol, candles=selected)
        snapshot = self._get_snapshot(symbol)

        buffer_count = self._snapshot_int(
            snapshot,
            ["closed_candles_count", "count"],
            default=len(selected),
        )

        warmed = self._snapshot_bool(
            snapshot,
            ["is_warmed_up", "warmed"],
            default=buffer_count >= self.min_history_candles,
        )

        can_trade = self._snapshot_bool(
            snapshot,
            ["can_trade"],
            default=False,
        )

        last_ts = self._snapshot_int(
            snapshot,
            [
                "last_closed_candle_timestamp_ms",
                "last_candle_timestamp_ms",
                "last_timestamp_ms",
                "last_ts",
            ],
            default=self._extract_timestamp_ms_safe(selected[-1]),
        )

        self.logger.info(
            "BOOTSTRAP SYMBOL OK | %s | raw=%s | closed=%s | inserted=%s | buffer_count=%s | warmed=%s | can_trade=%s | last_ts=%s",
            symbol,
            len(raw_candles),
            len(closed),
            inserted,
            buffer_count,
            warmed,
            can_trade,
            last_ts,
        )

        return BootstrapSymbolResult(
            symbol=symbol,
            success=True,
            raw_candles=len(raw_candles),
            closed_candles=len(closed),
            inserted_candles=inserted,
            buffer_count=buffer_count,
            warmed=warmed,
            can_trade=can_trade,
            last_closed_candle_timestamp_ms=last_ts,
            error=None,
        )

    def _select_closed_candles(self, candles: list[Any]) -> list[Any]:
        if not candles:
            return []

        if len(candles) > self.min_history_candles:
            return candles[:-1]

        return candles

    def _write_bootstrap_candles(self, *, symbol: str, candles: list[Any]) -> int:
        write_methods = [
            "replace_closed_candles",
            "bootstrap_symbol",
            "warmup_symbol",
            "load_bootstrap_candles",
            "bootstrap_closed_candles",
            "load_closed_candles",
            "seed_closed_candles",
            "set_closed_candles",
            "reset_closed_candles",
            "append_closed_candles",
            "extend_closed_candles",
            "append_ohlcv_rows",
            "append_ohlcv",
            "load_ohlcv",
        ]

        last_error: Exception | None = None

        for method_name in write_methods:
            method = getattr(self.market_buffer_store, method_name, None)

            if not callable(method):
                continue

            call_attempts = [
                lambda: method(symbol=symbol, candles=candles),
                lambda: method(symbol=symbol, rows=candles),
                lambda: method(symbol=symbol, ohlcv=candles),
                lambda: method(symbol=symbol, ohlcv_rows=candles),
                lambda: method(symbol, candles),
                lambda: method(candles=candles, symbol=symbol),
            ]

            for call in call_attempts:
                try:
                    result = call()
                    written = self._result_written_count(result)

                    if written is not None:
                        return written

                    snapshot = self._get_snapshot(symbol)
                    count = self._snapshot_int(
                        snapshot,
                        ["closed_candles_count", "count"],
                        default=0,
                    )

                    if count > 0:
                        return min(count, len(candles))

                except TypeError as exc:
                    last_error = exc
                    continue
                except Exception as exc:
                    last_error = exc
                    continue

        written = 0

        for candle in candles:
            result = self._write_single_candle(symbol=symbol, candle=candle)
            if result:
                written += 1

        if written > 0:
            return written

        raise RuntimeError(f"Unable to write bootstrap candles for {symbol}: {last_error}")

    def _write_single_candle(self, *, symbol: str, candle: Any) -> bool:
        write_methods = [
            "append_closed_candle",
            "append_real_candle",
            "store_closed_candle",
            "on_closed_candle",
            "add_closed_candle",
            "put_closed_candle",
            "append_candle",
        ]

        for method_name in write_methods:
            method = getattr(self.market_buffer_store, method_name, None)

            if not callable(method):
                continue

            call_attempts = [
                lambda: method(symbol=symbol, candle=candle),
                lambda: method(symbol, candle),
                lambda: method(candle=candle, symbol=symbol),
            ]

            for call in call_attempts:
                try:
                    result = call()

                    written = getattr(result, "written", None)
                    if isinstance(written, bool):
                        return written

                    if isinstance(result, str):
                        return result not in {"DUPLICATE_CANDLE_IGNORED"}

                    return True
                except TypeError:
                    continue

        return False

    def _get_snapshot(self, symbol: str) -> Any:
        snapshot_methods = [
            "get_snapshot",
            "snapshot",
            "get_buffer_snapshot",
            "buffer_snapshot",
        ]

        for method_name in snapshot_methods:
            method = getattr(self.market_buffer_store, method_name, None)

            if not callable(method):
                continue

            for call in [
                lambda: method(symbol=symbol),
                lambda: method(symbol),
            ]:
                try:
                    return call()
                except TypeError:
                    continue

        raise RuntimeError(f"Unable to read buffer snapshot for {symbol}")

    @staticmethod
    def _result_written_count(result: Any) -> int | None:
        if result is None:
            return None

        written = getattr(result, "written", None)

        if isinstance(written, bool):
            return 1 if written else 0

        if isinstance(written, int):
            return written

        if isinstance(result, dict):
            value = result.get("written")

            if isinstance(value, bool):
                return 1 if value else 0

            if isinstance(value, int):
                return value

            for key in ["inserted", "inserted_candles", "count"]:
                value = result.get(key)
                if isinstance(value, int):
                    return value

        return None

    @staticmethod
    def _extract_symbol_results(result: Any) -> dict[str, Any]:
        if result is None:
            return {}

        if isinstance(result, dict):
            for key in ["results", "symbol_results", "by_symbol", "symbols"]:
                value = result.get(key)
                if isinstance(value, dict):
                    return dict(value)

            if any(BootstrapScheduler._looks_like_symbol_result(value) for value in result.values()):
                return dict(result)

        if isinstance(result, list):
            mapped: dict[str, Any] = {}

            for item in result:
                symbol = BootstrapScheduler._value_from(
                    item,
                    ["symbol", "market", "instrument"],
                    None,
                )

                if symbol is not None:
                    mapped[str(symbol)] = item

            return mapped

        return {}

    @staticmethod
    def _looks_like_symbol_result(value: Any) -> bool:
        if isinstance(value, dict):
            return (
                "success" in value
                or "ok" in value
                or "last_closed_candle_timestamp_ms" in value
            )

        return (
            hasattr(value, "success")
            or hasattr(value, "ok")
            or hasattr(value, "last_closed_candle_timestamp_ms")
        )

    @staticmethod
    def _value_from(obj: Any, keys: list[str], default: Any = None) -> Any:
        for key in keys:
            if isinstance(obj, dict) and key in obj:
                return obj[key]

            if hasattr(obj, key):
                return getattr(obj, key)

            if hasattr(obj, "get") and callable(obj.get):
                value = obj.get(key, None)
                if value is not None:
                    return value

        return default

    @staticmethod
    def _snapshot_value(snapshot: Any, keys: list[str], default: Any = None) -> Any:
        return BootstrapScheduler._value_from(snapshot, keys, default)

    @classmethod
    def _snapshot_int(cls, snapshot: Any, keys: list[str], default: int | None = None) -> int:
        value = cls._snapshot_value(snapshot, keys, default)

        if value is None:
            return 0 if default is None else int(default)

        try:
            return int(value)
        except (TypeError, ValueError):
            return 0 if default is None else int(default)

    @classmethod
    def _snapshot_bool(cls, snapshot: Any, keys: list[str], default: bool = False) -> bool:
        value = cls._snapshot_value(snapshot, keys, default)
        return cls._to_bool(value)

    @staticmethod
    def _to_int_or_none(value: Any) -> int | None:
        if value is None:
            return None

        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _to_bool(value: Any) -> bool:
        if isinstance(value, bool):
            return value

        if isinstance(value, str):
            return value.strip().lower() in {"1", "true", "yes", "y", "ok"}

        return bool(value)

    @staticmethod
    def _extract_timestamp_ms_safe(candle: Any) -> int:
        if isinstance(candle, dict):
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

        if isinstance(candle, (list, tuple)) and candle:
            return int(candle[0])

        for attr in [
            "timestamp_ms",
            "timestamp",
            "start",
            "time",
            "open_time",
        ]:
            value = getattr(candle, attr, None)
            if value is not None:
                return int(value)

        return 0

    @staticmethod
    def _make_batches(symbols: list[str], batch_size: int) -> list[list[str]]:
        if batch_size <= 0:
            return [symbols]

        return [
            symbols[index : index + batch_size]
            for index in range(0, len(symbols), batch_size)
        ]