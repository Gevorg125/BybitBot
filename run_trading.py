import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from config.settings import settings
from config.logging import configure_logging, get_today_log_path
from exchange.exchange_factory import ExchangeFactory

from core.exchange_setup import ExchangeSetup
from core.system_runner import SystemRunner
from core.market_data_engine import MarketDataEngine
from core.microstructure_engine import MicrostructureEngine
from core.alpha_engine import AlphaEngine
from core.risk_engine import RiskEngine
from core.execution_engine import ExecutionEngine
from core.thread_safe_exchange import ThreadSafeExchangeProxy, ThreadHealth
from core.emergency_manager import EmergencyManager


BACKGROUND_AUDIT_INTERVAL_SECONDS = 30
BACKGROUND_AUDIT_MAX_BACKOFF_SECONDS = 120
BACKGROUND_AUDIT_MAX_CONSECUTIVE_ERRORS = 5


def print_startup_banner(symbols: list[str]):
    print("====================================")
    print("   BYBIT QUANT TRADING SYSTEM")
    print("====================================")
    print(f"TRADING MODE: {settings.mode}")
    print("MARKET TYPE:  USDT PERPETUAL FUTURES")
    print(f"SIMULATED EQUITY: {settings.simulated_equity_usdt} USDT")
    print("SYMBOLS:")
    for symbol in symbols:
        print(f" - {symbol}")
    print("LOG FILES:")
    print(" - logs/trading.log")
    print(f" - {get_today_log_path()}")
    print("KILL SWITCH FILE:")
    print(f" - {settings.kill_switch_file}")
    print("BACKGROUND AUDIT:")
    print(f" - every {BACKGROUND_AUDIT_INTERVAL_SECONDS} seconds")
    print("THREAD SAFETY:")
    print(" - enabled via ThreadSafeExchangeProxy")
    print("====================================")


def run_background_audit(
    execution_engine: ExecutionEngine,
    symbols: list[str],
    shutdown_event: threading.Event,
    thread_health: ThreadHealth,
):
    """
    Фоновый независимый аудит защиты.

    Важно:
    - поток НЕ открывает новые сделки;
    - поток использует тот же ThreadSafeExchangeProxy, что и основной цикл;
    - все ccxt-вызовы сериализуются через общий RLock;
    - при серии ошибок поток сообщает main о fatal-состоянии;
    - backoff растет экспоненциально, чтобы не устроить API storm.
    """

    logging.info("BACKGROUND AUDIT THREAD STARTED")

    consecutive_errors = 0
    backoff_seconds = 10

    while not shutdown_event.is_set():
        try:
            execution_engine.audit_protection_loop(symbols)

            consecutive_errors = 0
            backoff_seconds = 10

            for _ in range(BACKGROUND_AUDIT_INTERVAL_SECONDS):
                if shutdown_event.is_set():
                    break

                time.sleep(1)

        except KeyboardInterrupt:
            raise

        except Exception as e:
            consecutive_errors += 1

            logging.error(
                f"BACKGROUND AUDIT ERROR | "
                f"count={consecutive_errors} | "
                f"backoff={backoff_seconds}s | "
                f"error={e}"
            )

            if consecutive_errors >= BACKGROUND_AUDIT_MAX_CONSECUTIVE_ERRORS:
                thread_health.report_fatal(
                    source="AuditThread",
                    error=(
                        f"max consecutive errors reached: "
                        f"{consecutive_errors}; last_error={e}"
                    ),
                )
                break

            for _ in range(backoff_seconds):
                if shutdown_event.is_set():
                    break

                time.sleep(1)

            backoff_seconds = min(
                BACKGROUND_AUDIT_MAX_BACKOFF_SECONDS,
                backoff_seconds * 3,
            )

    logging.info("BACKGROUND AUDIT THREAD STOPPED")


def main():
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
    logging.warning("LAUNCHING BYBIT QUANT BOT IN FINAL DEMO MODE")
    logging.warning(f"UTC TIME: {datetime.now(timezone.utc).isoformat()}")
    logging.warning(f"DAILY LOG FILE: {get_today_log_path()}")
    logging.warning("==================================================")

    raw_exchange = ExchangeFactory.create()

    api_lock = threading.RLock()
    exchange = ThreadSafeExchangeProxy(raw_exchange, api_lock)

    logging.info(exchange.describe_lock_state())

    exchange_setup = ExchangeSetup(
        exchange=exchange,
        symbols=symbols,
        leverage=settings.default_leverage,
        max_time_drift_ms=settings.max_time_drift_ms,
    )
    exchange_setup.run()

    market_engine = MarketDataEngine(exchange)
    microstructure = MicrostructureEngine(exchange)
    alpha_engine = AlphaEngine()
    risk_engine = RiskEngine()
    execution_engine = ExecutionEngine(exchange)

    emergency_manager = EmergencyManager(
        risk_engine=risk_engine,
        execution_engine=execution_engine,
    )

    shutdown_event = threading.Event()
    thread_health = ThreadHealth()

    audit_thread = threading.Thread(
        target=run_background_audit,
        args=(execution_engine, symbols, shutdown_event, thread_health),
        name="AuditThread",
        daemon=False,
    )

    audit_thread.start()

    system = SystemRunner(
        exchange=exchange,
        market_engine=market_engine,
        microstructure=microstructure,
        alpha_engine=alpha_engine,
        risk_engine=risk_engine,
        execution_engine=execution_engine,
        thread_health=thread_health,
    )

    try:
        system.run(symbols)

        if thread_health.has_fatal_error():
            reason = thread_health.get_fatal_error() or "BACKGROUND_THREAD_FATAL"
            logging.critical(f"MAIN DETECTED THREAD FATAL | reason={reason}")
            emergency_manager.flatten_and_kill(symbols, reason)

    except KeyboardInterrupt:
        logging.warning("MANUAL SHUTDOWN DETECTED")

    except Exception as e:
        logging.critical(f"UNHANDLED MAIN ERROR | error={e}")

        try:
            emergency_manager.flatten_and_kill(
                symbols=symbols,
                reason=f"UNHANDLED_MAIN_ERROR:{e}",
            )
        except Exception as flatten_error:
            logging.critical(
                f"EMERGENCY MANAGER FAILED | error={flatten_error}"
            )

    finally:
        logging.warning("SHUTDOWN SEQUENCE STARTED")

        shutdown_event.set()

        audit_thread.join(timeout=30)

        if audit_thread.is_alive():
            logging.critical(
                "AUDIT THREAD DID NOT STOP WITHIN TIMEOUT | "
                "process will exit but thread may have been blocked in IO"
            )

        logging.warning("SHUTDOWN SEQUENCE FINISHED")


if __name__ == "__main__":
    main()