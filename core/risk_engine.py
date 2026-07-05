import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from config.settings import settings


@dataclass
class RiskDecision:
    allowed: bool
    reason: str = "OK"
    severity: str = "INFO"


class RiskEngine:
    """
    Portfolio-level Risk Engine.

    Важно:
    RiskEngine разделяет два типа решений:

    1. can_system_continue()
       Можно ли системе продолжать работать, делать heartbeat,
       audit protection и мониторить позиции.

    2. can_open_new_trade()
       Можно ли открывать новую сделку.

    MAX_OPEN_POSITIONS_REACHED — это НЕ авария.
    Это просто запрет новых входов.
    """

    def __init__(self):
        self.daily_realized_pnl = 0.0
        self.failed_execution_count = 0

        self.is_killed = False
        self.kill_reason: Optional[str] = None

        self._last_block_reason: Optional[str] = None

    # ======================================================
    # SYSTEM-LEVEL RISK
    # ======================================================

    def can_system_continue(
        self,
        account_state,
        active_positions: Optional[list[dict]] = None,
        open_orders: Optional[list[dict]] = None,
    ) -> bool:
        decision = self.evaluate_system(
            account_state=account_state,
            active_positions=active_positions or [],
            open_orders=open_orders or [],
        )

        if not decision.allowed:
            self._log_decision(decision)

        return decision.allowed

    def evaluate_system(
        self,
        account_state,
        active_positions: list[dict],
        open_orders: list[dict],
    ) -> RiskDecision:
        if self._kill_switch_file_exists():
            self.kill("KILL_SWITCH_FILE_EXISTS")
            return RiskDecision(False, "KILL_SWITCH_FILE_EXISTS", "CRITICAL")

        if self.is_killed:
            return RiskDecision(False, f"KILLED:{self.kill_reason}", "CRITICAL")

        equity = self._get_equity(account_state)

        if equity <= 0:
            self.kill("EQUITY_IS_ZERO_OR_NEGATIVE")
            return RiskDecision(False, "EQUITY_IS_ZERO_OR_NEGATIVE", "CRITICAL")

        if equity < settings.min_equity_usdt:
            self.kill("MIN_EQUITY_REACHED")
            return RiskDecision(False, "MIN_EQUITY_REACHED", "CRITICAL")

        if self.daily_realized_pnl <= -abs(settings.max_daily_loss_usdt):
            self.kill("MAX_DAILY_LOSS_REACHED")
            return RiskDecision(False, "MAX_DAILY_LOSS_REACHED", "CRITICAL")

        if self.failed_execution_count >= settings.stop_after_failed_executions:
            self.kill("TOO_MANY_FAILED_EXECUTIONS")
            return RiskDecision(False, "TOO_MANY_FAILED_EXECUTIONS", "CRITICAL")

        used_margin = self._estimate_used_margin(active_positions)
        used_margin_pct = used_margin / equity if equity > 0 else 0.0

        if used_margin_pct > settings.max_used_margin_pct:
            self.kill("MAX_USED_MARGIN_REACHED")
            return RiskDecision(False, "MAX_USED_MARGIN_REACHED", "CRITICAL")

        total_exposure = self._estimate_total_exposure(active_positions)
        total_exposure_pct = total_exposure / equity if equity > 0 else 0.0

        if total_exposure_pct > settings.max_total_exposure_pct:
            self.kill("MAX_TOTAL_EXPOSURE_REACHED")
            return RiskDecision(False, "MAX_TOTAL_EXPOSURE_REACHED", "CRITICAL")

        return RiskDecision(True, "OK", "INFO")

    # ======================================================
    # ENTRY-LEVEL RISK
    # ======================================================

    def can_open_new_trade(
        self,
        symbol: str,
        account_state,
        active_positions: list[dict],
        open_orders: list[dict],
    ) -> bool:
        decision = self.evaluate_entry(
            symbol=symbol,
            account_state=account_state,
            active_positions=active_positions,
            open_orders=open_orders,
        )

        if not decision.allowed:
            self._log_decision(decision, symbol=symbol)

        return decision.allowed

    def evaluate_entry(
        self,
        symbol: str,
        account_state,
        active_positions: list[dict],
        open_orders: list[dict],
    ) -> RiskDecision:
        system_decision = self.evaluate_system(
            account_state=account_state,
            active_positions=active_positions,
            open_orders=open_orders,
        )

        if not system_decision.allowed:
            return system_decision

        active_count = len(active_positions)

        if active_count >= settings.max_open_positions:
            return RiskDecision(
                False,
                "MAX_OPEN_POSITIONS_REACHED",
                "INFO",
            )

        equity = self._get_equity(account_state)

        symbol_exposure = 0.0

        for position in active_positions:
            if position.get("symbol") != symbol:
                continue

            symbol_exposure += self._position_notional(position)

        symbol_exposure_pct = symbol_exposure / equity if equity > 0 else 0.0

        if symbol_exposure_pct > settings.max_symbol_exposure_pct:
            return RiskDecision(
                False,
                "MAX_SYMBOL_EXPOSURE_REACHED",
                "WARNING",
            )

        return RiskDecision(True, "OK", "INFO")

    # ======================================================
    # BACKWARD COMPATIBILITY
    # ======================================================

    def can_trade(
        self,
        account_state,
        active_positions: Optional[list[dict]] = None,
        open_orders: Optional[list[dict]] = None,
    ) -> bool:
        return self.can_system_continue(
            account_state=account_state,
            active_positions=active_positions or [],
            open_orders=open_orders or [],
        )

    def can_open_symbol(
        self,
        symbol: str,
        account_state,
        active_positions: list[dict],
    ) -> bool:
        return self.can_open_new_trade(
            symbol=symbol,
            account_state=account_state,
            active_positions=active_positions,
            open_orders=[],
        )

    # ======================================================
    # EVENTS
    # ======================================================

    def on_execution_failed(self):
        self.failed_execution_count += 1

        logging.warning(
            f"RISK ENGINE | failed_execution_count={self.failed_execution_count}"
        )

        if self.failed_execution_count >= settings.stop_after_failed_executions:
            self.kill("TOO_MANY_FAILED_EXECUTIONS")

    def on_execution_success(self):
        self.failed_execution_count = 0

    def on_realized_pnl(self, pnl: float):
        self.daily_realized_pnl += float(pnl)

        logging.info(
            f"RISK ENGINE | daily_realized_pnl={self.daily_realized_pnl}"
        )

        if self.daily_realized_pnl <= -abs(settings.max_daily_loss_usdt):
            self.kill("MAX_DAILY_LOSS_REACHED")

    def kill(self, reason: str):
        if self.is_killed:
            return

        self.is_killed = True
        self.kill_reason = reason

        logging.critical(f"RISK ENGINE KILLED | reason={reason}")

    def reset_daily_pnl(self):
        self.daily_realized_pnl = 0.0
        logging.info("RISK ENGINE | daily pnl reset")

    # ======================================================
    # HELPERS
    # ======================================================

    def _log_decision(self, decision: RiskDecision, symbol: str | None = None):
        prefix = f"{symbol} | " if symbol else ""

        message = f"{prefix}RISK BLOCK | reason={decision.reason}"

        if decision.severity == "CRITICAL":
            logging.critical(message)
        elif decision.severity == "WARNING":
            logging.warning(message)
        else:
            if self._last_block_reason != decision.reason:
                logging.info(message)

        self._last_block_reason = decision.reason

    def _kill_switch_file_exists(self) -> bool:
        return Path(settings.kill_switch_file).exists()

    def _get_equity(self, account_state) -> float:
        return float(getattr(account_state, "equity", 0.0) or 0.0)

    def _estimate_total_exposure(self, positions: list[dict]) -> float:
        return sum(self._position_notional(position) for position in positions)

    def _estimate_used_margin(self, positions: list[dict]) -> float:
        total = 0.0

        for position in positions:
            margin = (
                position.get("initialMargin")
                or position.get("maintenanceMargin")
                or (position.get("info") or {}).get("positionIM")
                or 0
            )

            try:
                total += float(margin or 0)
            except Exception:
                continue

        return total

    def _position_notional(self, position: dict) -> float:
        contracts = position.get("contracts")
        mark_price = position.get("markPrice") or position.get("entryPrice")

        try:
            contracts_float = abs(float(contracts or 0))
            mark_price_float = float(mark_price or 0)
        except Exception:
            return 0.0

        return contracts_float * mark_price_float