import time
import logging
from pathlib import Path
from typing import Optional

from config.settings import settings
from core.types import AccountState
from core.position_guard import PositionGuard
from core.thread_safe_exchange import ThreadHealth


class SystemRunner:
    """
    Главный цикл торговой системы для длительного DEMO-запуска.

    Финальная версия:
    - поддерживает ThreadHealth;
    - если фоновый аудит умер, основной цикл останавливается;
    - все exchange-вызовы идут через ThreadSafeExchangeProxy;
    - max open positions не считается аварией;
    - если позиция уже есть, Alpha по этому символу не считается;
    - kill-switch проверяется даже во время ожидания;
    - используется anti-drift sleep: интервал цикла считается от начала цикла,
      а не просто time.sleep(N) после всей работы.
    """

    def __init__(
        self,
        exchange,
        market_engine,
        microstructure,
        alpha_engine,
        risk_engine,
        execution_engine,
        thread_health: Optional[ThreadHealth] = None,
    ):
        self.exchange = exchange
        self.market_data = market_engine
        self.microstructure = microstructure
        self.alpha_engine = alpha_engine
        self.risk_engine = risk_engine
        self.execution_engine = execution_engine
        self.thread_health = thread_health

        self.position_guard = PositionGuard(
            exchange=exchange,
            cooldown_seconds=60,
            failure_cooldown_seconds=30,
            block_if_any_position_exists=True,
            block_if_open_orders_exist=True,
        )

        self.symbols: list[str] = []

        self.loop_counter = 0

        self.hold_count = 0
        self.skipped_active_position_count = 0
        self.skipped_open_orders_count = 0
        self.skipped_risk_count = 0
        self.skipped_existing_position_count = 0

        self.trade_attempts = 0
        self.successful_trades = 0
        self.failed_trades = 0

        self.consecutive_loop_errors = 0
        self.max_consecutive_loop_errors = settings.max_consecutive_loop_errors

        self.last_status_log_time = 0.0
        self.status_log_interval_seconds = settings.status_log_interval_seconds

        self.last_heartbeat_time = 0.0
        self.heartbeat_interval_seconds = settings.heartbeat_interval_seconds

        self.last_protection_audit_time = 0.0
        self.protection_audit_interval_seconds = settings.protection_audit_interval_seconds

        self.last_position_limit_log_time = 0.0
        self.position_limit_log_interval_seconds = 300

        logging.basicConfig(level=logging.INFO)

    def run(self, symbols):
        self.symbols = list(symbols)

        logging.info("SYSTEM STARTED (LONG DEMO RUN MODE)")

        now = time.time()

        self.last_status_log_time = now
        self.last_heartbeat_time = now
        self.last_protection_audit_time = 0.0

        try:
            while True:
                cycle_started_at = time.time()

                if self._thread_fatal_detected():
                    reason = self.thread_health.get_fatal_error()
                    logging.critical(
                        f"BACKGROUND THREAD FATAL DETECTED | reason={reason}"
                    )
                    break

                if self._kill_switch_file_exists():
                    logging.critical(
                        f"KILL SWITCH FILE DETECTED | {settings.kill_switch_file}"
                    )
                    self.execution_engine.emergency_flatten(self.symbols)
                    break

                try:
                    self.loop_counter += 1

                    self._heartbeat_if_needed()
                    self._refresh_exchange_state()

                    balance = self.exchange.fetch_balance()

                    exchange_equity = (
                        balance.get("total", {}).get("USDT")
                        or balance.get("USDT")
                        or balance.get("info", {}).get("result", {}).get("USDT")
                        or 0
                    )

                    effective_equity = self._effective_equity(float(exchange_equity))
                    account_state = AccountState(float(effective_equity))

                    active_positions = self.position_guard.get_active_positions()
                    open_orders = self.position_guard.get_all_open_orders()

                    system_ok = self.risk_engine.can_system_continue(
                        account_state=account_state,
                        active_positions=active_positions,
                        open_orders=open_orders,
                    )

                    if not system_ok:
                        logging.critical(
                            "SYSTEM-LEVEL RISK BLOCK | emergency flatten and stop"
                        )
                        self.execution_engine.emergency_flatten(self.symbols)
                        break

                    self._protection_audit_if_needed()

                    for symbol in self.symbols:
                        self._process_symbol(
                            symbol=symbol,
                            account_state=account_state,
                        )

                    self._log_status_if_needed(account_state)

                    self.consecutive_loop_errors = 0

                    self._anti_drift_sleep(cycle_started_at)

                except Exception as e:
                    self.consecutive_loop_errors += 1

                    logging.error(
                        f"LOOP ERROR | count={self.consecutive_loop_errors} | "
                        f"error={e}"
                    )

                    if self.consecutive_loop_errors >= self.max_consecutive_loop_errors:
                        logging.critical(
                            "MAX CONSECUTIVE LOOP ERRORS REACHED | "
                            "emergency flatten and stop"
                        )
                        self.execution_engine.emergency_flatten(self.symbols)
                        break

                    self._responsive_sleep(5)

        except KeyboardInterrupt:
            logging.info("SYSTEM STOPPED MANUALLY")

    def _process_symbol(self, symbol: str, account_state: AccountState):
        active_position = self.position_guard.get_active_position(symbol)

        if active_position:
            self.skipped_active_position_count += 1
            return

        if self.position_guard.has_open_orders(symbol):
            self.skipped_open_orders_count += 1
            return

        active_positions = self.position_guard.get_active_positions()
        open_orders = self.position_guard.get_all_open_orders()

        entry_allowed = self.risk_engine.can_open_new_trade(
            symbol=symbol,
            account_state=account_state,
            active_positions=active_positions,
            open_orders=open_orders,
        )

        if not entry_allowed:
            self.skipped_risk_count += 1
            self._log_position_limit_if_needed(active_positions)
            return

        m = self.market_data.get_features(symbol)
        micro = self.microstructure.get_orderbook_features(symbol)

        if not m or not micro:
            logging.warning(f"{symbol} | DATA SKIPPED")
            return

        features = {**m, **micro}

        alpha_result = self.alpha_engine.evaluate(features)

        signal = alpha_result.signal
        confidence = alpha_result.confidence

        if signal == "HOLD":
            self.hold_count += 1
            return

        logging.info(
            f"{symbol} | SIGNAL | {signal} | "
            f"confidence={confidence:.2f} | reason={alpha_result.reason}"
        )

        if confidence <= 0.65:
            logging.info(
                f"{symbol} | SIGNAL SKIPPED | confidence too low"
            )
            return

        side = signal.lower()

        can_enter = self.position_guard.can_enter(
            symbol=symbol,
            side=side,
        )

        if not can_enter:
            return

        self.position_guard.register_attempt(symbol)
        self.trade_attempts += 1

        intent = {
            "symbol": symbol,
            "side": side,
            "equity": account_state.equity,
        }

        execution_result = self.execution_engine.execute(intent)

        if execution_result.success:
            self.successful_trades += 1
            self.risk_engine.on_execution_success()
            self.position_guard.register_trade(symbol, side)
            self._refresh_exchange_state()
            return

        if execution_result.reason == "ACTIVE_POSITION_ALREADY_EXISTS":
            self.skipped_existing_position_count += 1

            logging.warning(
                f"{symbol} | EXECUTION SKIPPED | active position already exists"
            )

            self._refresh_exchange_state()
            return

        self.failed_trades += 1
        self.risk_engine.on_execution_failed()

        logging.warning(
            f"{symbol} | EXECUTION FAILED | "
            f"reason={execution_result.reason}"
        )

        self._refresh_exchange_state()

    def _refresh_exchange_state(self):
        self.position_guard.refresh(self.symbols)

    def _heartbeat_if_needed(self):
        now = time.time()

        if now - self.last_heartbeat_time < self.heartbeat_interval_seconds:
            return

        try:
            server_time = self.exchange.fetch_time()

            if not server_time:
                raise RuntimeError("empty server time")

            logging.info(f"HEARTBEAT OK | bybit_server_time={server_time}")

            self.last_heartbeat_time = now

        except Exception as e:
            logging.error(f"HEARTBEAT FAILED | error={e}")
            raise

    def _protection_audit_if_needed(self):
        now = time.time()

        if now - self.last_protection_audit_time < self.protection_audit_interval_seconds:
            return

        self.execution_engine.audit_protection_loop(self.symbols)
        self.last_protection_audit_time = now

        self._refresh_exchange_state()

    def _log_status_if_needed(self, account_state: AccountState):
        now = time.time()

        if now - self.last_status_log_time < self.status_log_interval_seconds:
            return

        active_positions = self.position_guard.get_active_positions()
        open_orders = self.position_guard.get_all_open_orders()

        logging.info(
            f"STATUS | loops={self.loop_counter} | "
            f"effective_equity={account_state.equity} | "
            f"active_positions={len(active_positions)} | "
            f"open_orders={len(open_orders)} | "
            f"holds={self.hold_count} | "
            f"skipped_active_positions={self.skipped_active_position_count} | "
            f"skipped_open_orders={self.skipped_open_orders_count} | "
            f"skipped_existing_positions={self.skipped_existing_position_count} | "
            f"skipped_risk={self.skipped_risk_count} | "
            f"trade_attempts={self.trade_attempts} | "
            f"successful_trades={self.successful_trades} | "
            f"failed_trades={self.failed_trades}"
        )

        self.last_status_log_time = now

    def _log_position_limit_if_needed(self, active_positions: list[dict]):
        now = time.time()

        if now - self.last_position_limit_log_time < self.position_limit_log_interval_seconds:
            return

        if len(active_positions) >= settings.max_open_positions:
            logging.info(
                f"POSITION LIMIT REACHED | "
                f"active_positions={len(active_positions)} | "
                f"max_open_positions={settings.max_open_positions} | "
                f"new entries paused"
            )

            self.last_position_limit_log_time = now

    def _anti_drift_sleep(self, cycle_started_at: float):
        elapsed = time.time() - cycle_started_at

        sleep_seconds = max(
            0.1,
            float(settings.loop_interval_seconds) - elapsed,
        )

        if elapsed > float(settings.loop_interval_seconds):
            logging.warning(
                f"LOOP OVERRUN | elapsed={elapsed:.3f}s | "
                f"target={settings.loop_interval_seconds}s"
            )

        self._responsive_sleep(sleep_seconds)

    def _responsive_sleep(self, seconds: float):
        deadline = time.time() + seconds

        while time.time() < deadline:
            if self._thread_fatal_detected():
                raise RuntimeError("BACKGROUND_THREAD_FATAL")

            if self._kill_switch_file_exists():
                logging.critical(
                    f"KILL SWITCH FILE DETECTED DURING SLEEP | "
                    f"{settings.kill_switch_file}"
                )
                raise RuntimeError("KILL_SWITCH_TRIGGERED")

            time.sleep(0.2)

    def _thread_fatal_detected(self) -> bool:
        if self.thread_health is None:
            return False

        return self.thread_health.has_fatal_error()

    def _kill_switch_file_exists(self) -> bool:
        return Path(settings.kill_switch_file).exists()

    def _effective_equity(self, exchange_equity: float) -> float:
        if settings.simulated_equity_usdt and settings.simulated_equity_usdt > 0:
            return float(settings.simulated_equity_usdt)

        return float(exchange_equity)