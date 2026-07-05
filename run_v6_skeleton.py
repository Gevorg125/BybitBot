from __future__ import annotations

import asyncio
import inspect
import logging
import os
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from core.bootstrap_scheduler import BootstrapScheduler
from core.market_stream_skeleton import MarketStreamSkeleton
from core.readiness_gate import SignalReadinessGate
from core.signal_engine_skeleton import ReadOnlySignalEngineSkeleton


TRADING_MODE = "DEMO"
READ_ONLY = True

SYMBOLS = [
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
]

TIMEFRAME = "1m"
MIN_HISTORY_CANDLES = 120
BOOTSTRAP_FETCH_LIMIT = 130

LOG_DIR = Path("logs")
DAILY_LOG_DIR = LOG_DIR / "daily"


def setup_logging() -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    DAILY_LOG_DIR.mkdir(parents=True, exist_ok=True)

    today = datetime.now().strftime("%Y-%m-%d")

    log_file = LOG_DIR / "trading.log"
    daily_log_file = DAILY_LOG_DIR / f"trading_{today}.log"

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)

    for handler in list(root_logger.handlers):
        root_logger.removeHandler(handler)

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(threadName)s | %(message)s"
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    daily_file_handler = logging.FileHandler(daily_log_file, encoding="utf-8")
    daily_file_handler.setLevel(logging.INFO)
    daily_file_handler.setFormatter(formatter)

    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)
    root_logger.addHandler(daily_file_handler)

    return logging.getLogger("v6_skeleton")


def print_banner() -> None:
    print("====================================")
    print("   BYBIT QUANT SYSTEM — V6 SKELETON")
    print("====================================")
    print(f"TRADING MODE: {TRADING_MODE}")
    print("MODE: READ-ONLY SKELETON")
    print("NO ORDERS WILL BE SENT")
    print("NO POSITIONS WILL BE CLOSED")
    print("NO TP/SL WILL BE CHANGED")
    print("MARKET BUFFERS: ENABLED")
    print("REST BOOTSTRAP: ENABLED")
    print("SIGNAL READINESS GATE: ENABLED")
    print("READ-ONLY SIGNAL ENGINE: ENABLED")
    print("SYMBOLS:")
    for symbol in SYMBOLS:
        print(f" - {symbol}")
    print("LOG FILES:")
    print(" - logs/trading.log")
    print(f" - {DAILY_LOG_DIR.resolve()}\\trading_YYYY-MM-DD.log")
    print("SYSTEM EVENTS:")
    print(" - logs/daily/system_events_YYYY-MM-DD.csv")
    print("====================================")


async def maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def get_field(obj: Any, name: str, default: Any = None) -> Any:
    if obj is None:
        return default

    if isinstance(obj, dict):
        return obj.get(name, default)

    return getattr(obj, name, default)


def get_first_field(obj: Any, names: list[str], default: Any = None) -> Any:
    for name in names:
        value = get_field(obj, name, None)
        if value is not None:
            return value

    return default


def to_int_or_none(value: Any) -> int | None:
    if value is None:
        return None

    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def normalize_bootstrap_result(
    raw_result: Any,
    *,
    logger: logging.Logger,
) -> tuple[list[str], list[str], dict[str, int]]:
    successful_symbols: list[str] = []
    failed_symbols: list[str] = []
    watermarks: dict[str, int] = {}

    direct_successful = get_first_field(
        raw_result,
        ["successful_symbols", "successful", "ok_symbols"],
        None,
    )

    direct_failed = get_first_field(
        raw_result,
        ["failed_symbols", "failed", "error_symbols"],
        None,
    )

    direct_watermarks = get_first_field(
        raw_result,
        ["watermarks", "bootstrap_watermarks", "symbol_watermarks"],
        None,
    )

    if direct_successful is not None:
        if isinstance(direct_successful, dict):
            successful_symbols = list(direct_successful.keys())
        else:
            successful_symbols = list(direct_successful)

    if direct_failed is not None:
        if isinstance(direct_failed, dict):
            failed_symbols = list(direct_failed.keys())
        else:
            failed_symbols = list(direct_failed)

    if isinstance(direct_watermarks, dict):
        for symbol, timestamp in direct_watermarks.items():
            ts = to_int_or_none(timestamp)
            if ts is not None:
                watermarks[str(symbol)] = ts

    result_items = get_first_field(
        raw_result,
        ["results", "symbol_results", "symbols", "by_symbol"],
        None,
    )

    if result_items is None and isinstance(raw_result, dict):
        if any(_looks_like_bootstrap_symbol_result(value) for value in raw_result.values()):
            result_items = raw_result

    if isinstance(result_items, dict):
        for fallback_symbol, symbol_result in result_items.items():
            symbol = str(
                get_first_field(
                    symbol_result,
                    ["symbol", "market", "instrument"],
                    fallback_symbol,
                )
            )

            success = bool(get_first_field(symbol_result, ["success", "ok"], False))

            if success and symbol not in successful_symbols:
                successful_symbols.append(symbol)

            if not success and symbol not in failed_symbols:
                failed_symbols.append(symbol)

            watermark = to_int_or_none(
                get_first_field(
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

            if watermark is not None:
                watermarks[symbol] = watermark

    elif isinstance(result_items, list):
        for symbol_result in result_items:
            symbol = str(
                get_first_field(
                    symbol_result,
                    ["symbol", "market", "instrument"],
                    "",
                )
            )

            if not symbol:
                continue

            success = bool(get_first_field(symbol_result, ["success", "ok"], False))

            if success and symbol not in successful_symbols:
                successful_symbols.append(symbol)

            if not success and symbol not in failed_symbols:
                failed_symbols.append(symbol)

            watermark = to_int_or_none(
                get_first_field(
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

            if watermark is not None:
                watermarks[symbol] = watermark

    if not successful_symbols and watermarks:
        successful_symbols = list(watermarks.keys())

    failed_symbols = [
        symbol
        for symbol in failed_symbols
        if symbol not in set(successful_symbols)
    ]

    logger.info(
        "BOOTSTRAP RESULT NORMALIZED | successful=%s | failed=%s | watermarks=%s | raw_type=%s",
        successful_symbols,
        failed_symbols,
        watermarks,
        type(raw_result).__name__,
    )

    return successful_symbols, failed_symbols, watermarks


def _looks_like_bootstrap_symbol_result(value: Any) -> bool:
    if value is None:
        return False

    if isinstance(value, dict):
        return "success" in value or "last_closed_candle_timestamp_ms" in value

    return hasattr(value, "success") or hasattr(value, "last_closed_candle_timestamp_ms")


def create_exchange(logger: logging.Logger) -> Any:
    """
    Uses existing project exchange factory/client when available.
    Falls back to ccxt.bybit for REST OHLCV bootstrap.

    This function does NOT place orders.
    """

    try:
        import exchange.bybit_client as bybit_client_module

        factory_names = [
            "create_exchange",
            "create_bybit_exchange",
            "build_exchange",
            "build_bybit_exchange",
            "create_client",
            "create_bybit_client",
        ]

        for factory_name in factory_names:
            factory = getattr(bybit_client_module, factory_name, None)
            if not callable(factory):
                continue

            for kwargs in [
                {"mode": TRADING_MODE},
                {"trading_mode": TRADING_MODE},
                {"demo": True},
                {},
            ]:
                try:
                    client = factory(**kwargs)
                    exchange = unwrap_exchange(client)
                    if exchange is not None:
                        logger.info("Bybit exchange mode: %s", TRADING_MODE)
                        return exchange
                except TypeError:
                    continue

        client_class = getattr(bybit_client_module, "BybitClient", None)
        if client_class is not None:
            for kwargs in [
                {"mode": TRADING_MODE},
                {"trading_mode": TRADING_MODE},
                {"demo": True},
                {},
            ]:
                try:
                    client = client_class(**kwargs)
                    exchange = unwrap_exchange(client)
                    if exchange is not None:
                        logger.info("Bybit exchange mode: %s", TRADING_MODE)
                        return exchange
                except TypeError:
                    continue

    except Exception:
        logger.exception("PROJECT BYBIT CLIENT LOAD FAILED, FALLING BACK TO CCXT")

    try:
        import ccxt.async_support as ccxt

        exchange = ccxt.bybit(
            {
                "apiKey": os.getenv("BYBIT_API_KEY", ""),
                "secret": os.getenv("BYBIT_API_SECRET", ""),
                "enableRateLimit": True,
                "options": {
                    "defaultType": "swap",
                    "adjustForTimeDifference": True,
                },
            }
        )

        logger.warning(
            "USING DIRECT CCXT BYBIT FALLBACK | mode=%s | read_only=%s",
            TRADING_MODE,
            READ_ONLY,
        )

        return exchange

    except Exception as exc:
        raise RuntimeError("Unable to create Bybit exchange/client") from exc


def unwrap_exchange(client_or_exchange: Any) -> Any:
    if client_or_exchange is None:
        return None

    if hasattr(client_or_exchange, "fetch_ohlcv"):
        return client_or_exchange

    for attr in ["exchange", "client", "_exchange", "_client"]:
        candidate = getattr(client_or_exchange, attr, None)
        if candidate is not None and hasattr(candidate, "fetch_ohlcv"):
            return candidate

    return client_or_exchange


def create_market_buffers(logger: logging.Logger) -> Any:
    from core.market_buffers import MarketBufferStore

    attempts = [
        {
            "symbols": SYMBOLS,
            "timeframe": TIMEFRAME,
            "min_history_candles": MIN_HISTORY_CANDLES,
        },
        {
            "symbols": SYMBOLS,
            "timeframe": TIMEFRAME,
            "warmup_candles": MIN_HISTORY_CANDLES,
        },
        {
            "symbols": SYMBOLS,
            "min_history_candles": MIN_HISTORY_CANDLES,
        },
        {
            "symbols": SYMBOLS,
        },
        {},
    ]

    for kwargs in attempts:
        try:
            store = MarketBufferStore(**kwargs)
            logger.info("MARKET BUFFER STORE CREATED | kwargs=%s", kwargs)
            return store
        except TypeError:
            continue

    raise RuntimeError("Unable to create MarketBufferStore with known constructor patterns")


def filter_constructor_kwargs(cls: Any, kwargs: dict[str, Any]) -> dict[str, Any]:
    try:
        signature = inspect.signature(cls)
    except (TypeError, ValueError):
        return dict(kwargs)

    parameters = signature.parameters

    accepts_var_kwargs = any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )

    if accepts_var_kwargs:
        return dict(kwargs)

    accepted_names = {
        name
        for name, parameter in parameters.items()
        if name != "self"
        and parameter.kind
        in {
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        }
    }

    return {
        key: value
        for key, value in kwargs.items()
        if key in accepted_names
    }


def create_bootstrap_scheduler(
    *,
    exchange: Any,
    market_buffer_store: Any,
    logger: logging.Logger,
) -> BootstrapScheduler:
    common = {
        "exchange": exchange,
        "symbols": SYMBOLS,
        "timeframe": TIMEFRAME,
        "min_history_candles": MIN_HISTORY_CANDLES,
        "fetch_limit": BOOTSTRAP_FETCH_LIMIT,
        "limit": BOOTSTRAP_FETCH_LIMIT,
        "batch_size": 5,
    }

    raw_attempts = [
        {
            **common,
            "market_buffer_store": market_buffer_store,
        },
        {
            **common,
            "market_buffers": market_buffer_store,
        },
        {
            **common,
            "buffer_store": market_buffer_store,
        },
        {
            **common,
            "market_buffer_store": market_buffer_store,
            "logger": logger,
        },
        {
            **common,
            "market_buffers": market_buffer_store,
            "logger": logger,
        },
        {
            **common,
            "buffer_store": market_buffer_store,
            "logger": logger,
        },
    ]

    last_error: Exception | None = None

    for raw_kwargs in raw_attempts:
        kwargs = filter_constructor_kwargs(BootstrapScheduler, raw_kwargs)

        if "exchange" not in kwargs:
            continue

        if not any(
            key in kwargs
            for key in ["market_buffer_store", "market_buffers", "buffer_store"]
        ):
            continue

        try:
            scheduler = BootstrapScheduler(**kwargs)
            logger.info("BOOTSTRAP SCHEDULER CREATED | kwargs=%s", sorted(kwargs.keys()))
            return scheduler
        except TypeError as exc:
            last_error = exc
            continue
        except Exception as exc:
            last_error = exc
            continue

    fallback_attempts = [
        {
            "exchange": exchange,
            "market_buffer_store": market_buffer_store,
            "symbols": SYMBOLS,
            "timeframe": TIMEFRAME,
            "min_history_candles": MIN_HISTORY_CANDLES,
            "batch_size": 5,
        },
        {
            "exchange": exchange,
            "market_buffer_store": market_buffer_store,
            "symbols": SYMBOLS,
            "timeframe": TIMEFRAME,
            "min_history_candles": MIN_HISTORY_CANDLES,
        },
        {
            "exchange": exchange,
            "market_buffer_store": market_buffer_store,
            "symbols": SYMBOLS,
        },
    ]

    for kwargs in fallback_attempts:
        try:
            scheduler = BootstrapScheduler(**kwargs)
            logger.info("BOOTSTRAP SCHEDULER CREATED | kwargs=%s", sorted(kwargs.keys()))
            return scheduler
        except Exception as exc:
            last_error = exc
            continue

    raise RuntimeError(
        f"Unable to create BootstrapScheduler with known constructor patterns: {last_error}"
    )


def create_position_supervisor(exchange: Any, logger: logging.Logger) -> Any:
    try:
        from core.position_supervisor import PositionSupervisor

        attempts = [
            {
                "exchange": exchange,
                "symbols": SYMBOLS,
                "read_only": READ_ONLY,
            },
            {
                "exchange": exchange,
                "symbols": SYMBOLS,
            },
            {
                "client": exchange,
                "symbols": SYMBOLS,
                "read_only": READ_ONLY,
            },
            {
                "client": exchange,
                "symbols": SYMBOLS,
            },
            {},
        ]

        for kwargs in attempts:
            try:
                supervisor = PositionSupervisor(**kwargs)
                logger.info("POSITION SUPERVISOR CREATED | kwargs=%s", kwargs)
                return supervisor
            except TypeError:
                continue

        logger.warning("POSITION SUPERVISOR CONSTRUCTOR NOT MATCHED, USING NULL SUPERVISOR")
        return NullPositionSupervisor()

    except Exception:
        logger.exception("POSITION SUPERVISOR LOAD FAILED, USING NULL SUPERVISOR")
        return NullPositionSupervisor()


class NullPositionSupervisor:
    def __init__(self) -> None:
        self._running = False

    def start(self) -> None:
        self._running = True
        logging.getLogger("v6_skeleton").info("POSITION SUPERVISOR STARTED")

    def stop(self) -> None:
        self._running = False
        logging.getLogger("v6_skeleton").info("POSITION SUPERVISOR STOPPED")

    def get_snapshot(self) -> dict[str, Any]:
        return {
            "ok": True,
            "active_positions": 0,
            "active_symbols": [],
            "open_orders": 0,
            "open_order_symbols": [],
            "read_only": True,
        }


async def start_component(component: Any, logger: logging.Logger, name: str) -> None:
    method = getattr(component, "start", None)
    if callable(method):
        await maybe_await(method())
        return

    logger.info("%s HAS NO START METHOD", name)


async def stop_component(component: Any, logger: logging.Logger, name: str) -> None:
    method = getattr(component, "stop", None)
    if callable(method):
        await maybe_await(method())
        return

    logger.info("%s HAS NO STOP METHOD", name)


def get_position_supervisor_snapshot(supervisor: Any) -> dict[str, Any]:
    for method_name in ["get_snapshot", "snapshot", "get_state", "state"]:
        method = getattr(supervisor, method_name, None)
        if callable(method):
            try:
                snapshot = method()
                if isinstance(snapshot, dict):
                    return snapshot

                if hasattr(snapshot, "to_dict") and callable(snapshot.to_dict):
                    return dict(snapshot.to_dict())

                return {
                    "ok": True,
                    "raw": str(snapshot),
                }
            except Exception as exc:
                return {
                    "ok": False,
                    "error": repr(exc),
                }

    return {
        "ok": True,
    }


async def close_exchange(exchange: Any, logger: logging.Logger) -> None:
    close = getattr(exchange, "close", None)
    if callable(close):
        try:
            await maybe_await(close())
        except Exception:
            logger.exception("EXCHANGE CLOSE FAILED")


async def periodic_snapshots(
    *,
    stop_event: asyncio.Event,
    market_stream: MarketStreamSkeleton,
    logger: logging.Logger,
    interval_seconds: float = 30.0,
) -> None:
    while not stop_event.is_set():
        watchdog = market_stream.get_watchdog_snapshot()

        logger.info(
            "WSS WATCHDOG | total=%s | fresh=%s | stale=%s | never_seen=%s | stale_pct=%.2f | global_stale=%s",
            watchdog["total"],
            watchdog["fresh"],
            watchdog["stale"],
            watchdog["never_seen"],
            watchdog["stale_pct"],
            watchdog["global_stale"],
        )

        for symbol, snapshot in market_stream.get_buffer_snapshots().items():
            logger.info(
                "BUFFER SNAPSHOT | %s | count=%s | version=%s | aligned=%s | warmed=%s | can_trade=%s | synthetic_ratio=%s | last_ts=%s",
                symbol,
                snapshot.get("count"),
                snapshot.get("version"),
                snapshot.get("aligned"),
                snapshot.get("warmed"),
                snapshot.get("can_trade"),
                snapshot.get("synthetic_ratio"),
                snapshot.get("last_ts"),
            )

        await asyncio.sleep(interval_seconds)


async def readiness_and_signal_loop(
    *,
    stop_event: asyncio.Event,
    readiness_gate: SignalReadinessGate,
    signal_engine: ReadOnlySignalEngineSkeleton,
    market_stream: MarketStreamSkeleton,
    position_supervisor: Any,
    bootstrap_done: bool,
    bootstrap_successful_symbols: list[str],
    bootstrap_failed_symbols: list[str],
    bootstrap_watermarks: dict[str, int],
    interval_seconds: float = 10.0,
) -> None:
    while not stop_event.is_set():
        supervisor_snapshot = get_position_supervisor_snapshot(position_supervisor)
        watchdog_snapshot = market_stream.get_watchdog_snapshot()
        buffer_snapshots = market_stream.get_buffer_snapshots()

        readiness_snapshot = readiness_gate.evaluate(
            bootstrap_done=bootstrap_done,
            bootstrap_successful_symbols=bootstrap_successful_symbols,
            bootstrap_failed_symbols=bootstrap_failed_symbols,
            bootstrap_watermarks=bootstrap_watermarks,
            watchdog_snapshot=watchdog_snapshot,
            buffer_snapshots=buffer_snapshots,
            position_supervisor_snapshot=supervisor_snapshot,
            position_supervisor_ok=bool(supervisor_snapshot.get("ok", True)),
            read_only=READ_ONLY,
        )

        signal_engine.evaluate(
            readiness_snapshot=readiness_snapshot,
            buffer_snapshots=buffer_snapshots,
            watchdog_snapshot=watchdog_snapshot,
            position_supervisor_snapshot=supervisor_snapshot,
        )

        await asyncio.sleep(interval_seconds)


async def main() -> None:
    logger = setup_logging()
    print_banner()

    logger.warning("=" * 50)
    logger.warning("LAUNCHING V6 SKELETON IN READ-ONLY MODE")
    logger.warning("UTC TIME: %s", datetime.now(timezone.utc).isoformat())
    logger.warning("NO ORDER EXECUTION IS ENABLED")
    logger.warning("NO POSITIONS WILL BE CLOSED")
    logger.warning("NO TP/SL WILL BE CHANGED")
    logger.warning("MARKET BUFFERS ENABLED")
    logger.warning("REST BOOTSTRAP ENABLED")
    logger.warning("SIGNAL READINESS GATE ENABLED")
    logger.warning("READ-ONLY SIGNAL ENGINE ENABLED")
    logger.warning("=" * 50)

    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    for sig in [signal.SIGINT, signal.SIGTERM]:
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    exchange = create_exchange(logger)
    market_buffer_store = create_market_buffers(logger)
    position_supervisor = create_position_supervisor(exchange, logger)

    bootstrap_done = False
    bootstrap_successful_symbols: list[str] = []
    bootstrap_failed_symbols: list[str] = []
    bootstrap_watermarks: dict[str, int] = {}

    market_stream: MarketStreamSkeleton | None = None

    try:
        await start_component(position_supervisor, logger, "POSITION SUPERVISOR")

        bootstrap = create_bootstrap_scheduler(
            exchange=exchange,
            market_buffer_store=market_buffer_store,
            logger=logger,
        )

        bootstrap_run_result = bootstrap.run()
        bootstrap_result = await maybe_await(bootstrap_run_result)

        (
            bootstrap_successful_symbols,
            bootstrap_failed_symbols,
            bootstrap_watermarks,
        ) = normalize_bootstrap_result(
            bootstrap_result,
            logger=logger,
        )

        bootstrap_done = True

        logger.warning(
            "BOOTSTRAP SUMMARY | successful=%s | failed=%s | watermarks=%s",
            bootstrap_successful_symbols,
            bootstrap_failed_symbols,
            bootstrap_watermarks,
        )

        readiness_gate = SignalReadinessGate(
            symbols=SYMBOLS,
            logger=logger,
            log_every_evaluation=True,
        )

        signal_engine = ReadOnlySignalEngineSkeleton(
            symbols=SYMBOLS,
            market_buffers=market_buffer_store,
            logger=logger,
            min_candles=20,
            fast_window=5,
            slow_window=20,
            log_interval_seconds=30.0,
        )

        market_stream = MarketStreamSkeleton(
            symbols=SYMBOLS,
            market_buffers=market_buffer_store,
            bootstrap_watermarks=bootstrap_watermarks,
            timeframe=TIMEFRAME,
            logger=logger,
        )

        stream_task = asyncio.create_task(
            market_stream.run(stop_event),
            name="market_stream",
        )

        snapshots_task = asyncio.create_task(
            periodic_snapshots(
                stop_event=stop_event,
                market_stream=market_stream,
                logger=logger,
                interval_seconds=30.0,
            ),
            name="periodic_snapshots",
        )

        readiness_signal_task = asyncio.create_task(
            readiness_and_signal_loop(
                stop_event=stop_event,
                readiness_gate=readiness_gate,
                signal_engine=signal_engine,
                market_stream=market_stream,
                position_supervisor=position_supervisor,
                bootstrap_done=bootstrap_done,
                bootstrap_successful_symbols=bootstrap_successful_symbols,
                bootstrap_failed_symbols=bootstrap_failed_symbols,
                bootstrap_watermarks=bootstrap_watermarks,
                interval_seconds=10.0,
            ),
            name="readiness_and_signal_loop",
        )

        await stop_event.wait()

        for task in [stream_task, snapshots_task, readiness_signal_task]:
            task.cancel()

        await asyncio.gather(
            stream_task,
            snapshots_task,
            readiness_signal_task,
            return_exceptions=True,
        )

    except asyncio.CancelledError:
        logger.warning("ASYNC TASK CANCELLED")
        raise
    finally:
        logger.warning("V6 SKELETON SHUTDOWN STARTED")

        if market_stream is not None:
            await market_stream.stop()

        await stop_component(position_supervisor, logger, "POSITION SUPERVISOR")
        await close_exchange(exchange, logger)

        logger.warning("V6 SKELETON SHUTDOWN FINISHED")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.getLogger("v6_skeleton").warning("V6 SKELETON STOPPED MANUALLY")