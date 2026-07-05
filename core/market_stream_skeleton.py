from __future__ import annotations

import asyncio
import json
import logging
import socket
import time
from typing import Optional

import aiohttp
from aiohttp.resolver import ThreadedResolver

from core.journal_queue import JournalQueue
from core.wss_watchdog import WssWatchdog


class MarketStreamSkeleton:
    """
    S0 WebSocket skeleton.

    Важно:
    - только public market data;
    - только read-only;
    - никаких ордеров;
    - никаких сигналов;
    - никаких изменений позиций.

    Windows note:
    aiohttp может использовать aiodns, который иногда падает с:
    "Could not contact DNS servers".

    Поэтому S0 принудительно использует ThreadedResolver,
    то есть системный DNS resolver Windows.
    """

    MAINNET_PUBLIC_LINEAR_WS = "wss://stream.bybit.com/v5/public/linear"
    TESTNET_PUBLIC_LINEAR_WS = "wss://stream-testnet.bybit.com/v5/public/linear"

    def __init__(
        self,
        symbols: list[str],
        trading_mode: str,
        watchdog: WssWatchdog,
        journal_queue: Optional[JournalQueue] = None,
        reconnect_backoff_seconds: int = 5,
        max_reconnect_backoff_seconds: int = 60,
        log_throttle_seconds: int = 10,
    ):
        self.symbols = list(dict.fromkeys(symbols))
        self.trading_mode = trading_mode.upper().strip()
        self.watchdog = watchdog
        self.journal_queue = journal_queue

        self.reconnect_backoff_seconds = reconnect_backoff_seconds
        self.max_reconnect_backoff_seconds = max_reconnect_backoff_seconds
        self.log_throttle_seconds = log_throttle_seconds

        self.bybit_to_ccxt_symbol = {
            self._to_bybit_symbol(symbol): symbol
            for symbol in self.symbols
        }

        self._last_log_time: dict[str, float] = {}

    async def run(self, stop_event: asyncio.Event):
        backoff = self.reconnect_backoff_seconds

        while not stop_event.is_set():
            try:
                await self._connect_and_listen(stop_event)

                backoff = self.reconnect_backoff_seconds

            except asyncio.CancelledError:
                raise

            except Exception as e:
                logging.exception(f"MARKET STREAM ERROR | error={e}")

                self._emit_system_event(
                    event_type="WSS_STREAM_ERROR",
                    severity="ERROR",
                    message=str(e),
                    details={
                        "backoff": backoff,
                        "endpoint": self._get_endpoint(),
                        "symbols": self.symbols,
                    },
                )

                await self._sleep_or_stop(stop_event, backoff)

                backoff = min(
                    self.max_reconnect_backoff_seconds,
                    backoff * 2,
                )

    async def _connect_and_listen(self, stop_event: asyncio.Event):
        endpoint = self._get_endpoint()
        host = self._get_endpoint_host(endpoint)

        self._dns_preflight(host)

        topics = self._build_topics()

        logging.info(
            f"MARKET STREAM CONNECTING | endpoint={endpoint} | "
            f"symbols={len(self.symbols)} | topics={len(topics)}"
        )

        self._emit_system_event(
            event_type="WSS_CONNECTING",
            severity="INFO",
            message="Market stream connecting",
            details={
                "endpoint": endpoint,
                "symbols": self.symbols,
                "topics": topics,
                "dns_resolver": "ThreadedResolver",
            },
        )

        timeout = aiohttp.ClientTimeout(
            total=None,
            sock_connect=15,
            sock_read=60,
        )

        connector = aiohttp.TCPConnector(
            resolver=ThreadedResolver(),
            ttl_dns_cache=60,
            family=socket.AF_INET,
            ssl=True,
        )

        async with aiohttp.ClientSession(
            timeout=timeout,
            connector=connector,
        ) as session:
            async with session.ws_connect(
                endpoint,
                heartbeat=20,
                receive_timeout=30,
                autoping=True,
                autoclose=True,
            ) as ws:
                logging.info("MARKET STREAM CONNECTED")

                self._emit_system_event(
                    event_type="WSS_CONNECTED",
                    severity="INFO",
                    message="Market stream connected",
                    details={
                        "endpoint": endpoint,
                        "dns_resolver": "ThreadedResolver",
                    },
                )

                await self._subscribe(ws, topics)

                while not stop_event.is_set():
                    try:
                        message = await ws.receive(timeout=1.0)

                    except asyncio.TimeoutError:
                        continue

                    if message.type == aiohttp.WSMsgType.TEXT:
                        await self._handle_text_message(message.data)

                    elif message.type == aiohttp.WSMsgType.CLOSED:
                        raise RuntimeError("WebSocket closed")

                    elif message.type == aiohttp.WSMsgType.ERROR:
                        raise RuntimeError(f"WebSocket error: {ws.exception()}")

                    elif message.type in {
                        aiohttp.WSMsgType.CLOSE,
                        aiohttp.WSMsgType.CLOSING,
                    }:
                        raise RuntimeError("WebSocket closing")

    async def _subscribe(self, ws, topics: list[str]):
        payload = {
            "op": "subscribe",
            "args": topics,
        }

        await ws.send_str(json.dumps(payload))

        logging.info(f"MARKET STREAM SUBSCRIBE SENT | topics={topics}")

        self._emit_system_event(
            event_type="WSS_SUBSCRIBE_SENT",
            severity="INFO",
            message="Subscribe request sent",
            details={"topics": topics},
        )

    async def _handle_text_message(self, text: str):
        try:
            message = json.loads(text)

        except json.JSONDecodeError:
            logging.warning(f"MARKET STREAM INVALID JSON | text={text[:200]}")
            return

        if "op" in message:
            self._handle_operation_message(message)
            return

        topic = str(message.get("topic") or "")

        if not topic:
            return

        if topic.startswith("tickers."):
            self._handle_ticker_message(topic, message)
            return

        if topic.startswith("kline."):
            self._handle_kline_message(topic, message)
            return

    def _handle_operation_message(self, message: dict):
        op = message.get("op")
        success = message.get("success")
        ret_msg = message.get("ret_msg") or message.get("retMsg")

        logging.info(
            f"MARKET STREAM OP | op={op} | success={success} | msg={ret_msg}"
        )

        self._emit_system_event(
            event_type="WSS_OPERATION",
            severity="INFO" if success is not False else "WARNING",
            message="WebSocket operation response",
            details=message,
        )

    def _handle_ticker_message(self, topic: str, message: dict):
        bybit_symbol = topic.split(".", maxsplit=1)[1]
        symbol = self.bybit_to_ccxt_symbol.get(bybit_symbol, bybit_symbol)

        data = message.get("data") or {}

        exchange_timestamp = self._safe_int(
            data.get("ts")
            or message.get("ts")
            or message.get("creationTime")
        )

        self.watchdog.mark_update(
            symbol=symbol,
            topic=topic,
            exchange_timestamp=exchange_timestamp,
        )

        key = f"ticker:{symbol}"

        if self._should_log(key):
            last_price = data.get("lastPrice") or data.get("last")
            bid = data.get("bid1Price") or data.get("bid")
            ask = data.get("ask1Price") or data.get("ask")

            logging.info(
                f"WSS TICKER | {symbol} | "
                f"last={last_price} | bid={bid} | ask={ask}"
            )

            self._emit_system_event(
                event_type="WSS_TICKER",
                severity="INFO",
                symbol=symbol,
                message="Ticker update received",
                details={
                    "last": last_price,
                    "bid": bid,
                    "ask": ask,
                    "topic": topic,
                },
            )

    def _handle_kline_message(self, topic: str, message: dict):
        parts = topic.split(".")

        if len(parts) < 3:
            return

        bybit_symbol = parts[2]
        symbol = self.bybit_to_ccxt_symbol.get(bybit_symbol, bybit_symbol)

        data = message.get("data") or []

        if not isinstance(data, list):
            data = [data]

        for candle in data:
            if not isinstance(candle, dict):
                continue

            exchange_timestamp = self._safe_int(
                candle.get("timestamp")
                or message.get("ts")
                or message.get("creationTime")
            )

            self.watchdog.mark_update(
                symbol=symbol,
                topic=topic,
                exchange_timestamp=exchange_timestamp,
            )

            confirm = bool(candle.get("confirm"))
            start = candle.get("start")
            close = candle.get("close")

            key = f"kline:{symbol}:closed" if confirm else f"kline:{symbol}:live"

            if confirm:
                logging.info(
                    f"WSS KLINE CLOSED | {symbol} | "
                    f"start={start} | close={close} | confirm={confirm}"
                )

                self._emit_system_event(
                    event_type="WSS_KLINE_CLOSED",
                    severity="INFO",
                    symbol=symbol,
                    message="Closed kline received",
                    details={
                        "topic": topic,
                        "start": start,
                        "close": close,
                        "confirm": confirm,
                    },
                )

            elif self._should_log(key):
                logging.info(
                    f"WSS KLINE LIVE | {symbol} | "
                    f"start={start} | close={close} | confirm={confirm}"
                )

    def _build_topics(self) -> list[str]:
        topics: list[str] = []

        for symbol in self.symbols:
            bybit_symbol = self._to_bybit_symbol(symbol)

            topics.append(f"tickers.{bybit_symbol}")
            topics.append(f"kline.1.{bybit_symbol}")

        return topics

    def _to_bybit_symbol(self, ccxt_symbol: str) -> str:
        return (
            ccxt_symbol
            .replace("/", "")
            .replace(":USDT", "")
            .replace(":USD", "")
            .replace("-", "")
            .upper()
        )

    def _get_endpoint(self) -> str:
        if self.trading_mode == "TESTNET":
            return self.TESTNET_PUBLIC_LINEAR_WS

        return self.MAINNET_PUBLIC_LINEAR_WS

    def _get_endpoint_host(self, endpoint: str) -> str:
        value = (
            endpoint
            .replace("wss://", "")
            .replace("ws://", "")
            .split("/", maxsplit=1)[0]
        )

        return value.split(":", maxsplit=1)[0]

    def _dns_preflight(self, host: str):
        try:
            addresses = socket.getaddrinfo(host, 443, family=socket.AF_INET)

            logging.info(
                f"DNS PREFLIGHT OK | host={host} | addresses={len(addresses)}"
            )

            self._emit_system_event(
                event_type="DNS_PREFLIGHT_OK",
                severity="INFO",
                message="DNS preflight ok",
                details={
                    "host": host,
                    "addresses": len(addresses),
                },
            )

        except Exception as e:
            logging.error(f"DNS PREFLIGHT FAILED | host={host} | error={e}")

            self._emit_system_event(
                event_type="DNS_PREFLIGHT_FAILED",
                severity="ERROR",
                message=str(e),
                details={"host": host},
            )

            raise

    def _should_log(self, key: str) -> bool:
        now = time.time()
        last_time = self._last_log_time.get(key, 0.0)

        if now - last_time < self.log_throttle_seconds:
            return False

        self._last_log_time[key] = now
        return True

    async def _sleep_or_stop(
        self,
        stop_event: asyncio.Event,
        seconds: float,
    ):
        deadline = time.time() + seconds

        while time.time() < deadline:
            if stop_event.is_set():
                return

            await asyncio.sleep(0.2)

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

    def _safe_int(self, value) -> int | None:
        try:
            if value is None or value == "":
                return None

            return int(value)

        except Exception:
            return None