import asyncio
import logging
from datetime import datetime, timezone

from config.settings import settings
from config.logging import configure_logging, get_today_log_path
from exchange.exchange_factory import ExchangeFactory

from core.bootstrap_scheduler import BootstrapScheduler
from core.journal_queue import JournalQueue
from core.journal_writer import JournalWriter
from core.market_buffers import MarketBufferStore
from core.market_stream_skeleton import MarketStreamSkeleton
from core.position_supervisor import PositionSupervisor
from core.wss_watchdog import WssWatchdog


WATCHDOG_LOG_INTERVAL_SECONDS = 30
BUFFER_LOG_INTERVAL_SECONDS = 30

BOOTSTRAP_TIMEFRAME = "1m"
BOOTSTRAP_MIN_HISTORY_CANDLES = 120
BOOTSTRAP_MAX_RETRIES = 3
BOOTSTRAP_SYMBOL_RETRY_BACKOFF_SECONDS = 5
BOOTSTRAP_RATE_LIMIT_SLEEP_SECONDS = 0.25

BOOTSTRAP_BATCH_SIZE = 5
BOOTSTRAP_BATCH_PAUSE_SECONDS = 10
BOOTSTRAP_SYMBOL_PAUSE_SECONDS = 0.5

INDICATOR_MIN_READY_CANDLES = 120


def print_startup_banner(symbols: list[str]):
    print("====================================")
    print("   BYBIT QUANT SYSTEM — V6 SKELETON")
    print("====================================")
    print(f"TRADING MODE: {settings.mode}")
    print("MODE: READ-ONLY SKELETON")
    print("NO ORDERS WILL BE SENT")
    print("NO POSITIONS WILL BE CLOSED")
    print("NO TP/SL WILL BE CHANGED")
    print("MARKET BUFFERS: ENABLED")
    print("REST BOOTSTRAP: ENABLED")
    print("SYMBOLS:")
    for symbol in symbols:
        print(f" - {symbol}")
    print("LOG FILES:")
    print(" - logs/trading.log")
    print(f" - {get_today_log_path()}")
    print("SYSTEM EVENTS:")
    print(" - logs/daily/system_events_YYYY-MM-DD.csv")
    print("====================================")


async def watchdog_monitor(
    watchdog: WssWatchdog,
    journal_queue: JournalQueue,
    stop_event: asyncio.Event,
):
    while not stop_event.is_set():
        snapshot = watchdog.snapshot()

        logging.info(
            "WSS WATCHDOG | "
            f"total={snapshot.total_symbols} | "
            f"fresh={len(snapshot.fresh_symbols)} | "
            f"stale={len(snapshot.stale_symbols)} | "
            f"never_seen={len(snapshot.never_seen_symbols)} | "
            f"stale_pct={snapshot.stale_pct:.2f} | "
            f"global_stale={snapshot.is_global_stale}"
        )

        journal_queue.put_system_event(
            event_type="WSS_WATCHDOG_SNAPSHOT",
            severity="WARNING" if snapshot.is_global_stale else "INFO",
            message="Watchdog snapshot",
            details={
                "total_symbols": snapshot.total_symbols,
                "fresh_symbols": snapshot.fresh_symbols,
                "stale_symbols": snapshot.stale_symbols,
                "never_seen_symbols": snapshot.never_seen_symbols,
                "stale_pct": snapshot.stale_pct,
                "is_global_stale": snapshot.is_global_stale,
                "ages": snapshot.ages,
            },
        )

        await sleep_or_stop(stop_event, WATCHDOG_LOG_INTERVAL_SECONDS)


async def buffer_monitor(
    market_buffer_store: MarketBufferStore,
    symbols: list[str],
    journal_queue: JournalQueue,
    stop_event: asyncio.Event,
):
    while not stop_event.is_set():
        details = {}

        for symbol in symbols:
            description = market_buffer_store.describe_symbol(symbol)
            details[symbol] = description

            logging.info(
                "BUFFER SNAPSHOT | "
                f"{symbol} | "
                f"count={description.get('count')} | "
                f"version={description.get('buffer_version')} | "
                f"aligned={description.get('is_time_aligned')} | "
                f"warmed={description.get('is_warmed_up')} | "
                f"can_trade={description.get('can_trade')} | "
                f"synthetic_ratio={description.get('synthetic_ratio')} | "
                f"last_ts={description.get('last_timestamp_ms')}"
            )

        journal_queue.put_system_event(
            event_type="MARKET_BUFFER_SNAPSHOT",
            severity="INFO",
            message="Market buffer snapshot",
            details=details,
        )

        await sleep_or_stop(stop_event, BUFFER_LOG_INTERVAL_SECONDS)


async def sleep_or_stop(stop_event: asyncio.Event, seconds: float):
    deadline = asyncio.get_running_loop().time() + seconds

    while asyncio.get_running_loop().time() < deadline:
        if stop_event.is_set():
            return

        await asyncio.sleep(0.2)


async def async_main():
    log_level = getattr(logging, settings.log_level.upper(), logging.INFO)

    configure_logging(
        log_file="trading.log",
        daily_prefix="trading",
        level=log_level,
    )

    settings.validate_exchange_credentials()

    symbols = settings.symbols

    if not symbols:
        raise RuntimeError(
            "No trading symbols configured. Check TRADING_SYMBOLS in .env"
        )

    print_startup_banner(symbols)

    logging.warning("==================================================")
    logging.warning("LAUNCHING V6 SKELETON IN READ-ONLY MODE")
    logging.warning(f"UTC TIME: {datetime.now(timezone.utc).isoformat()}")
    logging.warning("NO ORDER EXECUTION IS ENABLED")
    logging.warning("MARKET BUFFERS ENABLED")
    logging.warning("REST BOOTSTRAP ENABLED")
    logging.warning("==================================================")

    exchange = ExchangeFactory.create()

    journal_queue = JournalQueue(max_size=10000)

    journal_writer = JournalWriter(
        journal_queue=journal_queue,
        flush_interval_seconds=2,
        batch_size=500,
    )
    journal_writer.start()

    journal_queue.put_system_event(
        event_type="V6_SKELETON_STARTED",
        severity="INFO",
        message="V6 skeleton started",
        details={
            "mode": settings.mode,
            "symbols": symbols,
            "read_only": True,
            "market_buffers_enabled": True,
            "rest_bootstrap_enabled": True,
        },
    )

    market_buffer_store = MarketBufferStore(
        symbols=symbols,
        buffer_size=300,
        interval_ms=60_000,
        indicator_min_ready_candles=INDICATOR_MIN_READY_CANDLES,
        max_consecutive_synthetic_candles=3,
        max_synthetic_candle_ratio=0.10,
        synthetic_ratio_lookback=60,
        allow_synthetic_overwrite=True,
        synthetic_overwrite_window_seconds=5,
        max_market_data_stale_seconds=5,
    )

    position_supervisor = PositionSupervisor(
        exchange=exchange,
        configured_symbols=symbols,
        journal_queue=journal_queue,
        refresh_interval_seconds=30,
    )

    position_supervisor.refresh_once()

    bootstrap_scheduler = BootstrapScheduler(
        exchange=exchange,
        market_buffer_store=market_buffer_store,
        symbols=symbols,
        journal_queue=journal_queue,
        timeframe=BOOTSTRAP_TIMEFRAME,
        min_history_candles=BOOTSTRAP_MIN_HISTORY_CANDLES,
        fetch_extra_candles=10,
        max_retries=BOOTSTRAP_MAX_RETRIES,
        symbol_retry_backoff_seconds=BOOTSTRAP_SYMBOL_RETRY_BACKOFF_SECONDS,
        rate_limit_sleep_seconds=BOOTSTRAP_RATE_LIMIT_SLEEP_SECONDS,
        batch_size=BOOTSTRAP_BATCH_SIZE,
        batch_pause_seconds=BOOTSTRAP_BATCH_PAUSE_SECONDS,
        symbol_pause_seconds=BOOTSTRAP_SYMBOL_PAUSE_SECONDS,
    )

    bootstrap_results = bootstrap_scheduler.run()
    bootstrap_watermarks = bootstrap_scheduler.get_successful_watermarks(
        bootstrap_results
    )

    successful_bootstrap_symbols = [
        symbol for symbol, result in bootstrap_results.items()
        if result.success
    ]

    failed_bootstrap_symbols = [
        symbol for symbol, result in bootstrap_results.items()
        if not result.success
    ]

    logging.warning(
        "BOOTSTRAP SUMMARY | "
        f"successful={successful_bootstrap_symbols} | "
        f"failed={failed_bootstrap_symbols} | "
        f"watermarks={bootstrap_watermarks}"
    )

    journal_queue.put_system_event(
        event_type="BOOTSTRAP_SUMMARY",
        severity="WARNING" if failed_bootstrap_symbols else "INFO",
        message="Bootstrap summary",
        details={
            "successful": successful_bootstrap_symbols,
            "failed": failed_bootstrap_symbols,
            "watermarks": bootstrap_watermarks,
        },
    )

    position_supervisor.start()

    watchdog = WssWatchdog(
        symbols=symbols,
        max_stale_seconds=5,
        global_stale_symbol_pct=0.20,
    )

    market_stream = MarketStreamSkeleton(
        symbols=symbols,
        trading_mode=settings.mode,
        watchdog=watchdog,
        journal_queue=journal_queue,
        market_buffer_store=market_buffer_store,
        bootstrap_last_closed_timestamps=bootstrap_watermarks,
        reconnect_backoff_seconds=5,
        max_reconnect_backoff_seconds=60,
        log_throttle_seconds=10,
    )

    stop_event = asyncio.Event()

    tasks = [
        asyncio.create_task(
            market_stream.run(stop_event),
            name="MarketStreamSkeleton",
        ),
        asyncio.create_task(
            watchdog_monitor(
                watchdog=watchdog,
                journal_queue=journal_queue,
                stop_event=stop_event,
            ),
            name="WssWatchdogMonitor",
        ),
        asyncio.create_task(
            buffer_monitor(
                market_buffer_store=market_buffer_store,
                symbols=symbols,
                journal_queue=journal_queue,
                stop_event=stop_event,
            ),
            name="MarketBufferMonitor",
        ),
    ]

    try:
        await asyncio.gather(*tasks)

    except KeyboardInterrupt:
        logging.warning("MANUAL SHUTDOWN DETECTED")

    except asyncio.CancelledError:
        logging.warning("ASYNC TASK CANCELLED")
        raise

    finally:
        logging.warning("V6 SKELETON SHUTDOWN STARTED")

        stop_event.set()

        for task in tasks:
            task.cancel()

        await asyncio.gather(*tasks, return_exceptions=True)

        position_supervisor.stop(timeout=10)

        journal_queue.put_system_event(
            event_type="V6_SKELETON_STOPPED",
            severity="INFO",
            message="V6 skeleton stopped",
            details={
                "market_buffers_enabled": True,
                "rest_bootstrap_enabled": True,
            },
        )

        journal_writer.stop(timeout=10)

        logging.warning("V6 SKELETON SHUTDOWN FINISHED")


def main():
    try:
        asyncio.run(async_main())

    except KeyboardInterrupt:
        logging.warning("V6 SKELETON STOPPED MANUALLY")


if __name__ == "__main__":
    main()