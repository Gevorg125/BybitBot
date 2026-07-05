from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Optional

from core.journal_queue import JournalQueue
from core.market_buffers import (
    DEFAULT_INTERVAL_MS,
    MarketBufferStore,
    MarketCandle,
    now_ms,
)


@dataclass(frozen=True)
class BootstrapSymbolResult:
    symbol: str
    success: bool
    candles_requested: int
    candles_received: int
    candles_closed: int
    candles_inserted: int
    last_closed_candle_timestamp_ms: int | None
    attempts: int
    error: str = ""


class BootstrapScheduler:
    """
    REST Bootstrap Warmup для V6.

    Назначение:
    - до запуска WSS загрузить исторические закрытые свечи;
    - заполнить MarketBufferStore;
    - не использовать текущую незакрытую свечу;
    - избежать ожидания 120 минут после старта.

    S1.1/S2 версия:
    - работает синхронно;
    - symbols обрабатываются батчами;
    - после каждого symbol есть пауза;
    - после каждого batch есть пауза;
    - не торгует;
    - не меняет позиции.
    """

    def __init__(
        self,
        exchange,
        market_buffer_store: MarketBufferStore,
        symbols: list[str],
        journal_queue: Optional[JournalQueue] = None,
        timeframe: str = "1m",
        min_history_candles: int = 120,
        fetch_extra_candles: int = 10,
        max_retries: int = 3,
        symbol_retry_backoff_seconds: int = 5,
        rate_limit_sleep_seconds: float = 0.25,
        batch_size: int = 5,
        batch_pause_seconds: int = 10,
        symbol_pause_seconds: float = 0.5,
    ):
        self.exchange = exchange
        self.market_buffer_store = market_buffer_store
        self.symbols = list(dict.fromkeys(symbols))
        self.journal_queue = journal_queue

        self.timeframe = timeframe
        self.min_history_candles = int(min_history_candles)
        self.fetch_extra_candles = int(fetch_extra_candles)
        self.max_retries = int(max_retries)
        self.symbol_retry_backoff_seconds = int(symbol_retry_backoff_seconds)
        self.rate_limit_sleep_seconds = float(rate_limit_sleep_seconds)
        self.batch_size = int(batch_size)
        self.batch_pause_seconds = int(batch_pause_seconds)
        self.symbol_pause_seconds = float(symbol_pause_seconds)

        self.interval_ms = self._timeframe_to_ms(timeframe)

        if self.min_history_candles <= 0:
            raise ValueError("min_history_candles must be positive")

        if self.batch_size <= 0:
            raise ValueError("batch_size must be positive")

    def run(self) -> dict[str, BootstrapSymbolResult]:
        logging.warning(
            "BOOTSTRAP SCHEDULER STARTED | "
            f"symbols={len(self.symbols)} | "
            f"timeframe={self.timeframe} | "
            f"min_history_candles={self.min_history_candles} | "
            f"batch_size={self.batch_size}"
        )

        self._emit_system_event(
            event_type="BOOTSTRAP_SCHEDULER_STARTED",
            severity="INFO",
            message="Bootstrap scheduler started",
            details={
                "symbols": self.symbols,
                "timeframe": self.timeframe,
                "min_history_candles": self.min_history_candles,
                "batch_size": self.batch_size,
            },
        )

        results: dict[str, BootstrapSymbolResult] = {}

        batches = self._make_batches(self.symbols, self.batch_size)

        for batch_index, batch in enumerate(batches, start=1):
            logging.info(
                "BOOTSTRAP BATCH STARTED | "
                f"batch={batch_index}/{len(batches)} | symbols={batch}"
            )

            self._emit_system_event(
                event_type="BOOTSTRAP_BATCH_STARTED",
                severity="INFO",
                message="Bootstrap batch started",
                details={
                    "batch_index": batch_index,
                    "total_batches": len(batches),
                    "symbols": batch,
                },
            )

            for symbol in batch:
                result = self.bootstrap_symbol(symbol)
                results[symbol] = result

                severity = "INFO" if result.success else "ERROR"

                self._emit_system_event(
                    event_type="BOOTSTRAP_SYMBOL_FINISHED",
                    severity=severity,
                    symbol=symbol,
                    message="Bootstrap symbol finished",
                    details=result.__dict__,
                )

                if self.symbol_pause_seconds > 0:
                    time.sleep(self.symbol_pause_seconds)

            if batch_index < len(batches) and self.batch_pause_seconds > 0:
                logging.info(
                    "BOOTSTRAP BATCH PAUSE | "
                    f"seconds={self.batch_pause_seconds}"
                )
                time.sleep(self.batch_pause_seconds)

        successful = [
            symbol for symbol, result in results.items()
            if result.success
        ]

        failed = [
            symbol for symbol, result in results.items()
            if not result.success
        ]

        logging.warning(
            "BOOTSTRAP SCHEDULER FINISHED | "
            f"successful={len(successful)} | failed={len(failed)} | "
            f"failed_symbols={failed}"
        )

        self._emit_system_event(
            event_type="BOOTSTRAP_SCHEDULER_FINISHED",
            severity="WARNING" if failed else "INFO",
            message="Bootstrap scheduler finished",
            details={
                "successful": successful,
                "failed": failed,
                "results": {
                    symbol: result.__dict__
                    for symbol, result in results.items()
                },
            },
        )

        return results

    def bootstrap_symbol(self, symbol: str) -> BootstrapSymbolResult:
        requested_limit = self.min_history_candles + self.fetch_extra_candles

        last_error = ""

        for attempt in range(1, self.max_retries + 1):
            try:
                logging.info(
                    "BOOTSTRAP SYMBOL STARTED | "
                    f"{symbol} | attempt={attempt}/{self.max_retries} | "
                    f"timeframe={self.timeframe} | limit={requested_limit}"
                )

                raw_candles = self._fetch_ohlcv(
                    symbol=symbol,
                    timeframe=self.timeframe,
                    limit=requested_limit,
                )

                time.sleep(self.rate_limit_sleep_seconds)

                closed_candles = self._filter_closed_candles(
                    symbol=symbol,
                    raw_candles=raw_candles,
                )

                if len(closed_candles) < self.min_history_candles:
                    raise RuntimeError(
                        "Not enough closed candles: "
                        f"required={self.min_history_candles}, "
                        f"received_closed={len(closed_candles)}, "
                        f"received_raw={len(raw_candles)}"
                    )

                selected_candles = closed_candles[-self.min_history_candles:]

                inserted = 0

                for candle in selected_candles:
                    result = self.market_buffer_store.append_real_candle(
                        symbol=symbol,
                        candle=candle,
                    )

                    if result.written:
                        inserted += 1

                snapshot = self.market_buffer_store.get_snapshot(symbol)

                last_timestamp = (
                    int(snapshot.timestamp_array[-1])
                    if snapshot.timestamp_array.size
                    else None
                )

                logging.info(
                    "BOOTSTRAP SYMBOL OK | "
                    f"{symbol} | raw={len(raw_candles)} | "
                    f"closed={len(closed_candles)} | "
                    f"inserted={inserted} | "
                    f"buffer_count={snapshot.closed_candles_count} | "
                    f"warmed={snapshot.is_warmed_up} | "
                    f"can_trade={snapshot.can_trade} | "
                    f"last_ts={last_timestamp}"
                )

                return BootstrapSymbolResult(
                    symbol=symbol,
                    success=True,
                    candles_requested=requested_limit,
                    candles_received=len(raw_candles),
                    candles_closed=len(closed_candles),
                    candles_inserted=inserted,
                    last_closed_candle_timestamp_ms=last_timestamp,
                    attempts=attempt,
                    error="",
                )

            except Exception as e:
                last_error = str(e)

                logging.warning(
                    "BOOTSTRAP SYMBOL FAILED | "
                    f"{symbol} | attempt={attempt}/{self.max_retries} | "
                    f"error={last_error}"
                )

                self._emit_system_event(
                    event_type="BOOTSTRAP_SYMBOL_ATTEMPT_FAILED",
                    severity="WARNING",
                    symbol=symbol,
                    message=last_error,
                    details={
                        "attempt": attempt,
                        "max_retries": self.max_retries,
                    },
                )

                if attempt < self.max_retries:
                    time.sleep(self.symbol_retry_backoff_seconds)

        return BootstrapSymbolResult(
            symbol=symbol,
            success=False,
            candles_requested=requested_limit,
            candles_received=0,
            candles_closed=0,
            candles_inserted=0,
            last_closed_candle_timestamp_ms=None,
            attempts=self.max_retries,
            error=last_error,
        )

    def get_successful_watermarks(
        self,
        results: dict[str, BootstrapSymbolResult],
    ) -> dict[str, int]:
        watermarks: dict[str, int] = {}

        for symbol, result in results.items():
            if not result.success:
                continue

            if result.last_closed_candle_timestamp_ms is None:
                continue

            watermarks[symbol] = int(result.last_closed_candle_timestamp_ms)

        return watermarks

    def _fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str,
        limit: int,
    ) -> list[list[Any]]:
        raw = self.exchange.fetch_ohlcv(
            symbol=symbol,
            timeframe=timeframe,
            limit=limit,
        )

        if raw is None:
            return []

        return list(raw)

    def _filter_closed_candles(
        self,
        symbol: str,
        raw_candles: list[list[Any]],
    ) -> list[MarketCandle]:
        result: list[MarketCandle] = []

        current_time_ms = now_ms()

        for row in raw_candles:
            if len(row) < 6:
                continue

            timestamp_ms = int(row[0])

            candle_close_time_ms = timestamp_ms + self.interval_ms

            if candle_close_time_ms > current_time_ms:
                continue

            candle = MarketCandle(
                symbol=symbol,
                timestamp_ms=timestamp_ms,
                open=float(row[1]),
                high=float(row[2]),
                low=float(row[3]),
                close=float(row[4]),
                volume=float(row[5]),
                is_synthetic=False,
                is_final=True,
                received_at_ms=current_time_ms,
                source="REST_BOOTSTRAP",
            )

            result.append(candle)

        result.sort(key=lambda item: item.timestamp_ms)

        deduplicated: list[MarketCandle] = []
        seen: set[int] = set()

        for candle in result:
            if candle.timestamp_ms in seen:
                continue

            seen.add(candle.timestamp_ms)
            deduplicated.append(candle)

        return deduplicated

    def _make_batches(
        self,
        symbols: list[str],
        batch_size: int,
    ) -> list[list[str]]:
        return [
            symbols[index:index + batch_size]
            for index in range(0, len(symbols), batch_size)
        ]

    def _timeframe_to_ms(self, timeframe: str) -> int:
        normalized = timeframe.strip().lower()

        if normalized.endswith("m"):
            minutes = int(normalized[:-1])
            return minutes * 60_000

        if normalized.endswith("h"):
            hours = int(normalized[:-1])
            return hours * 60 * 60_000

        if normalized.endswith("d"):
            days = int(normalized[:-1])
            return days * 24 * 60 * 60_000

        if normalized == "1":
            return DEFAULT_INTERVAL_MS

        raise ValueError(f"Unsupported timeframe for bootstrap: {timeframe}")

    def _emit_system_event(
        self,
        event_type: str,
        severity: str,
        message: str,
        details: dict,
        symbol: str = "",
    ):
        if not self.journal_queue:
            return

        self.journal_queue.put_system_event(
            event_type=event_type,
            severity=severity,
            symbol=symbol,
            message=message,
            details=details,
        )