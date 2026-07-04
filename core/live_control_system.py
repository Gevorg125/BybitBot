import time
import logging
from dataclasses import dataclass


# -----------------------------
# SYSTEM STATE
# -----------------------------

@dataclass
class SystemHealth:
    api_ok: bool
    balance_ok: bool
    reconciliation_ok: bool
    execution_ok: bool
    latency_ok: bool


# -----------------------------
# MODES
# -----------------------------

class TradingMode:
    PAPER = "paper"
    LIVE = "live"
    KILLED = "killed"


# -----------------------------
# LIVE CONTROL SYSTEM
# -----------------------------

class LiveControlSystem:
    def __init__(
        self,
        exchange,
        risk_engine,
        reconciliation_engine,
        latency_threshold_ms=1500,
    ):
        self.exchange = exchange
        self.risk = risk_engine
        self.reconciliation = reconciliation_engine

        self.mode = TradingMode.PAPER
        self.latency_threshold_ms = latency_threshold_ms

        self.killed = False

        logging.basicConfig(level=logging.INFO)

    # -----------------------------
    # MAIN HEALTH CHECK
    # -----------------------------

    def evaluate_system_health(self) -> SystemHealth:

        try:
            balance = self.exchange.fetch_balance()
            api_ok = balance is not None
        except Exception:
            api_ok = False

        try:
            reconciliation_ok = self.reconciliation.check_sync()
        except Exception:
            reconciliation_ok = False

        execution_ok = True  # placeholder (can be extended)

        latency_ok = self._check_latency()

        balance_ok = api_ok and balance.get("total", {}).get("USDT", 0) > 0

        return SystemHealth(
            api_ok=api_ok,
            balance_ok=balance_ok,
            reconciliation_ok=reconciliation_ok,
            execution_ok=execution_ok,
            latency_ok=latency_ok,
        )

    # -----------------------------
    # DECISION ENGINE
    # -----------------------------

    def should_trade(self, account_state) -> bool:

        if self.killed:
            return False

        # global risk gate
        if not self.risk.can_trade(account_state):
            logging.warning("Risk engine blocked trading")
            return False

        health = self.evaluate_system_health()

        # -----------------------------
        # HARD FAIL CONDITIONS
        # -----------------------------

        if not health.api_ok:
            self.kill("API FAILURE")
            return False

        if not health.balance_ok:
            self.kill("BALANCE FAILURE")
            return False

        if not health.reconciliation_ok:
            self.kill("RECONCILIATION FAILURE")
            return False

        if not health.latency_ok:
            logging.warning("High latency detected - switching to PAPER")
            self.mode = TradingMode.PAPER
            return False

        return True

    # -----------------------------
    # MODE CONTROL
    # -----------------------------

    def enable_live(self):
        self.mode = TradingMode.LIVE
        logging.info("LIVE TRADING ENABLED")

    def enable_paper(self):
        self.mode = TradingMode.PAPER
        logging.info("PAPER TRADING ENABLED")

    def kill(self, reason: str):
        self.killed = True
        self.mode = TradingMode.KILLED
        logging.error(f"SYSTEM KILLED: {reason}")

    # -----------------------------
    # LATENCY CHECK (simplified)
    # -----------------------------

    def _check_latency(self) -> bool:

        start = time.time()

        try:
            self.exchange.fetch_time()
        except Exception:
            return False

        latency_ms = (time.time() - start) * 1000

        return latency_ms < self.latency_threshold_ms