from __future__ import annotations

import asyncio
import json
import logging
import socket
import time
from dataclasses import dataclass
from typing import Any

import aiohttp


@dataclass(frozen=True)
class WatchdogSnapshot:
    total: int
    fresh: int
    stale: int
    never_seen: int
    stale_pct: float
    global_stale: bool
    fresh_symbols: list[str]
    stale_symbols: list[str]
    never_seen_symbols: list[str]
    per_symbol: dict[str, dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "fresh": self.fresh,
            "stale": self.stale,
            "never_seen": self.never_seen,
            "stale_pct": self.stale_pct,
            "global_stale": self.global_stale,
            "fresh_symbols": list(self.fresh_symbols),
            "stale_symbols": list(self.stale_symbols),
            "never_seen_symbols": list(self.never_seen_symbols),
            "per_symbol": dict(self.per_symbol),
        }


class MarketStreamSkeleton:
    """
    Public Bybit WSS market stream for V6 read-only skeleton.

    Guarantees:
    - sends no orders;
    - closes no positions;
    - changes no TP/SL;
    - stores live candles only as unfinalized;
    - appends only confirm=True candles as real closed candles;
    - ignores closed WSS candles with timestamp <= REST bootstrap watermark.
    """

    def __init__(
        self,
        *,
        symbols: list[str],
        market_buffers: Any,
        bootstrap_watermarks: dict[str, int] | None = None,
        endpoint: str = "wss://stream.bybit.com/v5/public/linear",
        timeframe: str = "1m",
        watchdog_stale_after_seconds: float = 30.0,
        ticker_log_interval_seconds: float = 15.0,
        live_kline_log_interval_seconds: float = 10.0,
        logger: logging.Logger | None = None,
    ) -> None:
        if not symbols:
            raise ValueError("MarketStreamSkeleton requires at least one symbol")

        self.symbols = list(symbols)
        self.market_buffers = market_buffers
        self.bootstrap_watermarks = dict(bootstrap_watermarks or {})
        self.endpoint = endpoint
        self.timeframe = timeframe
        self.watchdog_stale_after_seconds = float(watchdog_stale_after_seconds)
        self.ticker_log_interval_seconds = float(ticker_log_interval_seconds)
        self.live_kline_log_interval_seconds = float(live_kline_log_interval_seconds)
        self.logger = logger or logging.getLogger(__name__)

        self._bybit_to_symbol = {
            self._to_bybit_symbol(symbol): symbol
            for symbol in self.symbols
        }

        self._last_seen_monotonic: dict[str, float] = {}
        self._last_ticker: dict[str, dict[str, Any]] = {}
        self._last_live_kline: dict[str, dict[str, Any]] = {}
        self._last_closed_kline: dict[str, dict[str, Any]] = {}

        self._last_ticker_log_monotonic: dict[str, float] = {}
        self._last_live_kline_log_monotonic: dict[str, float] = {}

        self._running = False
        self._stop_event: asyncio.Event | None = None

    @property
    def running(self) -> bool:
        return self._running

    async def run(self, stop_event: asyncio.Event) -> None:
        self._stop_event = stop_event
        self._running = True

        try:
            await self._dns_preflight()
            await self._run_forever(stop_event)
        finally:
            self._running = False

    async def stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()

    def get_watchdog_snapshot(self) -> dict[str, Any]:
        now = time.monotonic()

        fresh_symbols: list[str] = []
        stale_symbols: list[str] = []
        never_seen_symbols: list[str] = []
        per_symbol: dict[str, dict[str, Any]] = {}

        for symbol in self.symbols:
            last_seen = self._last_seen_monotonic.get(symbol)

            if last_seen is None:
                never_seen_symbols.append(symbol)
                per_symbol[symbol] = {
                    "fresh": False,
                    "stale": True,
                    "never_seen": True,
                    "age_seconds": None,
                }
                continue

            age = now - last_seen
            fresh = age <= self.watchdog_stale_after_seconds

            if fresh:
                fresh_symbols.append(symbol)
            else:
                stale_symbols.append(symbol)

            per_symbol[symbol] = {
                "fresh": fresh,
                "stale": not fresh,
                "never_seen": False,
                "age_seconds": round(age, 3),
            }

        total = len(self.symbols)
        stale_total = len(stale_symbols) + len(never_seen_symbols)
        fresh_total = len(fresh_symbols)
        stale_pct = stale_total / total if total else 1.0
        global_stale = stale_total > 0

        return WatchdogSnapshot(
            total=total,
            fresh=fresh_total,
            stale=stale_total,
            never_seen=len(never_seen_symbols),
            stale_pct=stale_pct,
            global_stale=global_stale,
            fresh_symbols=fresh_symbols,
            stale_symbols=stale_symbols,
            never_seen_symbols=never_seen_symbols,
            per_symbol=per_symbol,
        ).to_dict()

    def get_buffer_snapshots(self) -> dict[str, dict[str, Any]]:
        snapshots: dict[str, dict[str, Any]] = {}

        bulk = self._try_call_noargs(
            self.market_buffers,
            [
                "get_snapshots",
                "snapshot_all",
                "get_all_snapshots",
                "snapshots",
            ],
        )

        if isinstance(bulk, dict):
            for symbol in self.symbols:
                if symbol in bulk:
                    snapshots[symbol] = self._snapshot_to_dict(bulk[symbol])

        for symbol in self.symbols:
            if symbol in snapshots:
                continue

            snapshot = self._try_call_symbol(
                self.market_buffers,
                [
                    "get_snapshot",
                    "snapshot",
                    "get_buffer_snapshot",
                    "buffer_snapshot",
                ],
                symbol,
            )

            if snapshot is not None:
                snapshots[symbol] = self._snapshot_to_dict(snapshot)

        return snapshots

    async def _run_forever(self, stop_event: asyncio.Event) -> None:
        reconnect_delay = 3.0

        while not stop_event.is_set():
            try:
                await self._connect_once(stop_event)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.exception("MARKET STREAM ERROR")

            if not stop_event.is_set():
                self.logger.warning(
                    "MARKET STREAM RECONNECTING | delay_seconds=%.1f",
                    reconnect_delay,
                )
                await asyncio.sleep(reconnect_delay)

    async def _connect_once(self, stop_event: asyncio.Event) -> None:
        timeout = aiohttp.ClientTimeout(total=None, connect=20, sock_connect=20, sock_read=None)
        resolver = aiohttp.ThreadedResolver()
        connector = aiohttp.TCPConnector(resolver=resolver, ttl_dns_cache=300)

        topics = self._build_topics()

        self.logger.info(
            "MARKET STREAM CONNECTING | endpoint=%s | symbols=%s | topics=%s",
            self.endpoint,
            len(self.symbols),
            len(topics),
        )

        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            async with session.ws_connect(
                self.endpoint,
                heartbeat=20,
                receive_timeout=60,
                autoping=True,
            ) as ws:
                self.logger.info("MARKET STREAM CONNECTED")

                await ws.send_json(
                    {
                        "op": "subscribe",
                        "args": topics,
                    }
                )

                self.logger.info("MARKET STREAM SUBSCRIBE SENT | topics=%s", topics)

                async for message in ws:
                    if stop_event.is_set():
                        break

                    if message.type == aiohttp.WSMsgType.TEXT:
                        await self._handle_text(message.data)
                    elif message.type == aiohttp.WSMsgType.ERROR:
                        raise RuntimeError(f"WSS error: {ws.exception()}")
                    elif message.type in {
                        aiohttp.WSMsgType.CLOSE,
                        aiohttp.WSMsgType.CLOSED,
                        aiohttp.WSMsgType.CLOSING,
                    }:
                        break

    async def _handle_text(self, raw: str) -> None:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            self.logger.warning("MARKET STREAM BAD JSON | raw=%s", raw[:500])
            return

        op = payload.get("op")
        if op:
            self.logger.info(
                "MARKET STREAM OP | op=%s | success=%s | msg=%s",
                op,
                payload.get("success"),
                payload.get("ret_msg") or payload.get("msg"),
            )
            return

        topic = payload.get("topic")
        if not topic:
            return

        if topic.startswith("tickers."):
            self._handle_ticker(topic, payload)
            return

        if topic.startswith("kline."):
            self._handle_kline(topic, payload)
            return

    def _handle_ticker(self, topic: str, payload: dict[str, Any]) -> None:
        bybit_symbol = topic.split(".")[-1]
        symbol = self._bybit_to_symbol.get(bybit_symbol)

        if symbol is None:
            return

        data = payload.get("data") or {}
        self._mark_seen(symbol)

        last = data.get("lastPrice")
        bid = data.get("bid1Price")
        ask = data.get("ask1Price")

        ticker = {
            "symbol": symbol,
            "last": self._to_float_or_none(last),
            "bid": self._to_float_or_none(bid),
            "ask": self._to_float_or_none(ask),
            "raw": data,
        }

        self._last_ticker[symbol] = ticker

        if self._should_log_ticker(symbol):
            self.logger.info(
                "WSS TICKER | %s | last=%s | bid=%s | ask=%s",
                symbol,
                last,
                bid,
                ask,
            )

    def _handle_kline(self, topic: str, payload: dict[str, Any]) -> None:
        parts = topic.split(".")
        if len(parts) < 3:
            return

        bybit_symbol = parts[-1]
        symbol = self._bybit_to_symbol.get(bybit_symbol)

        if symbol is None:
            return

        rows = payload.get("data") or []
        if isinstance(rows, dict):
            rows = [rows]

        for row in rows:
            candle = self._normalize_kline(symbol, row)
            if candle is None:
                continue

            self._mark_seen(symbol)

            confirm = bool(candle["confirm"])
            start_ts = int(candle["start"])

            if confirm:
                self._handle_closed_candle(symbol, candle, start_ts)
            else:
                self._handle_live_candle(symbol, candle, start_ts)

    def _handle_live_candle(self, symbol: str, candle: dict[str, Any], start_ts: int) -> None:
        self._last_live_kline[symbol] = candle

        action = self._store_live_candle(symbol, candle)

        if self._should_log_live_kline(symbol):
            self.logger.info(
                "WSS KLINE LIVE | %s | start=%s | close=%s | confirm=False | buffer_action=%s",
                symbol,
                start_ts,
                candle["close"],
                action,
            )

    def _handle_closed_candle(self, symbol: str, candle: dict[str, Any], start_ts: int) -> None:
        watermark = self.bootstrap_watermarks.get(symbol)

        if watermark is not None and start_ts <= int(watermark):
            self.logger.info(
                "WSS KLINE CLOSED IGNORED BY BOOTSTRAP WATERMARK | %s | start=%s | watermark_ts=%s",
                symbol,
                start_ts,
                watermark,
            )
            return

        self._last_closed_kline[symbol] = candle

        action = self._store_closed_candle(symbol, candle)

        self.logger.info(
            "WSS KLINE CLOSED | %s | start=%s | close=%s | confirm=True | buffer_action=%s",
            symbol,
            start_ts,
            candle["close"],
            action,
        )

    def _should_log_ticker(self, symbol: str) -> bool:
        now = time.monotonic()
        previous = self._last_ticker_log_monotonic.get(symbol)

        if previous is None or now - previous >= self.ticker_log_interval_seconds:
            self._last_ticker_log_monotonic[symbol] = now
            return True

        return False

    def _should_log_live_kline(self, symbol: str) -> bool:
        now = time.monotonic()
        previous = self._last_live_kline_log_monotonic.get(symbol)

        if previous is None or now - previous >= self.live_kline_log_interval_seconds:
            self._last_live_kline_log_monotonic[symbol] = now
            return True

        return False

    def _store_live_candle(self, symbol: str, candle: dict[str, Any]) -> str:
        result = self._try_buffer_write(
            [
                "store_unfinalized_candle",
                "update_unfinalized_candle",
                "append_unfinalized_candle",
                "put_live_candle",
                "on_live_candle",
                "append_live_candle",
                "update_live_candle",
                "store_live_candle",
            ],
            symbol,
            candle,
        )

        if isinstance(result, str):
            return result

        action = getattr(result, "action", None)
        if isinstance(action, str):
            return action

        return "UNFINALIZED_CANDLE_STORED"

    def _store_closed_candle(self, symbol: str, candle: dict[str, Any]) -> str:
        result = self._try_buffer_write(
            [
                "append_closed_candle",
                "append_real_candle",
                "store_closed_candle",
                "on_closed_candle",
                "add_closed_candle",
                "put_closed_candle",
                "append_candle",
            ],
            symbol,
            candle,
        )

        if isinstance(result, str):
            return result

        action = getattr(result, "action", None)
        if isinstance(action, str):
            return action

        return "REAL_CANDLE_APPENDED"

    def _try_buffer_write(
        self,
        method_names: list[str],
        symbol: str,
        candle: dict[str, Any],
    ) -> Any:
        for method_name in method_names:
            method = getattr(self.market_buffers, method_name, None)
            if not callable(method):
                continue

            call_attempts = [
                lambda: method(symbol=symbol, candle=candle),
                lambda: method(symbol, candle),
                lambda: method(candle=candle, symbol=symbol),
                lambda: method(candle),
            ]

            for call in call_attempts:
                try:
                    return call()
                except TypeError:
                    continue

        return None

    def _normalize_kline(self, symbol: str, row: dict[str, Any]) -> dict[str, Any] | None:
        try:
            start = int(row["start"])

            return {
                "symbol": symbol,
                "start": start,
                "timestamp": start,
                "timestamp_ms": start,
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row.get("volume", 0.0)),
                "turnover": float(row.get("turnover", 0.0)),
                "confirm": bool(row.get("confirm", False)),
                "is_final": bool(row.get("confirm", False)),
                "source": "WSS",
                "raw": row,
            }
        except (KeyError, TypeError, ValueError):
            self.logger.warning("BAD WSS KLINE ROW | symbol=%s | row=%s", symbol, row)
            return None

    def _build_topics(self) -> list[str]:
        topics: list[str] = []

        interval = self._timeframe_to_bybit_interval(self.timeframe)

        for symbol in self.symbols:
            bybit_symbol = self._to_bybit_symbol(symbol)
            topics.append(f"tickers.{bybit_symbol}")
            topics.append(f"kline.{interval}.{bybit_symbol}")

        return topics

    def _mark_seen(self, symbol: str) -> None:
        self._last_seen_monotonic[symbol] = time.monotonic()

    async def _dns_preflight(self) -> None:
        host = self.endpoint.split("://", 1)[-1].split("/", 1)[0].split(":", 1)[0]

        try:
            addresses = await asyncio.to_thread(socket.getaddrinfo, host, 443)
            self.logger.info(
                "DNS PREFLIGHT OK | host=%s | addresses=%s",
                host,
                len(addresses),
            )
        except Exception:
            self.logger.exception("DNS PREFLIGHT FAILED | host=%s", host)
            raise

    @staticmethod
    def _to_bybit_symbol(symbol: str) -> str:
        base, rest = symbol.split("/", 1)
        quote = rest.split(":", 1)[0]
        return f"{base}{quote}".replace("-", "").replace("_", "").upper()

    @staticmethod
    def _timeframe_to_bybit_interval(timeframe: str) -> str:
        mapping = {
            "1m": "1",
            "3m": "3",
            "5m": "5",
            "15m": "15",
            "30m": "30",
            "1h": "60",
            "4h": "240",
            "1d": "D",
        }

        return mapping.get(timeframe, timeframe)

    @staticmethod
    def _to_float_or_none(value: Any) -> float | None:
        if value is None:
            return None

        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _snapshot_to_dict(snapshot: Any) -> dict[str, Any]:
        if snapshot is None:
            return {}

        if isinstance(snapshot, dict):
            result = dict(snapshot)
        elif hasattr(snapshot, "to_dict") and callable(snapshot.to_dict):
            result = dict(snapshot.to_dict())
        else:
            result = {}

            for key in [
                "symbol",
                "count",
                "closed_candles_count",
                "version",
                "buffer_version",
                "aligned",
                "is_time_aligned",
                "warmed",
                "is_warmed_up",
                "can_trade",
                "synthetic_ratio",
                "last_ts",
                "last_timestamp_ms",
                "last_candle_timestamp_ms",
                "last_candle_is_synthetic",
                "last_candle_is_final",
            ]:
                if hasattr(snapshot, key):
                    result[key] = getattr(snapshot, key)

        if result.get("count") is None and result.get("closed_candles_count") is not None:
            result["count"] = result["closed_candles_count"]

        if result.get("version") is None and result.get("buffer_version") is not None:
            result["version"] = result["buffer_version"]

        if result.get("aligned") is None and result.get("is_time_aligned") is not None:
            result["aligned"] = result["is_time_aligned"]

        if result.get("warmed") is None and result.get("is_warmed_up") is not None:
            result["warmed"] = result["is_warmed_up"]

        if result.get("last_ts") is None and result.get("last_timestamp_ms") is not None:
            result["last_ts"] = result["last_timestamp_ms"]

        if result.get("last_ts") is None and result.get("last_candle_timestamp_ms") is not None:
            result["last_ts"] = result["last_candle_timestamp_ms"]

        return result

    @staticmethod
    def _try_call_noargs(target: Any, method_names: list[str]) -> Any:
        for method_name in method_names:
            method = getattr(target, method_name, None)
            if callable(method):
                try:
                    return method()
                except TypeError:
                    continue

        return None

    @staticmethod
    def _try_call_symbol(target: Any, method_names: list[str], symbol: str) -> Any:
        for method_name in method_names:
            method = getattr(target, method_name, None)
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

        return None