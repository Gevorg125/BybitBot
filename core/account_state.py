import time
from dataclasses import dataclass
from typing import Optional


@dataclass
class AccountState:
    total_balance: float = 0.0
    available_balance: float = 0.0
    used_margin: float = 0.0
    currency: str = "USDT"
    last_update: float = 0.0


class AccountStateTracker:
    def __init__(self, exchange, refresh_interval_sec: int = 10):
        self.exchange = exchange
        self.refresh_interval_sec = refresh_interval_sec
        self.state = AccountState()

    # -----------------------------
    # MAIN SYNC METHOD
    # -----------------------------

    def sync(self, force: bool = False):
        now = time.time()

        if not force and (now - self.state.last_update) < self.refresh_interval_sec:
            return self.state

        balance = self.exchange.fetch_balance()

        # Bybit / ccxt normalization
        usdt = balance.get("USDT", {})

        total = usdt.get("total", 0.0)
        free = usdt.get("free", 0.0)
        used = usdt.get("used", 0.0)

        self.state.total_balance = float(total or 0.0)
        self.state.available_balance = float(free or 0.0)
        self.state.used_margin = float(used or 0.0)
        self.state.last_update = now

        return self.state

    # -----------------------------
    # SAFE CHECKS FOR RISK ENGINE
    # -----------------------------

    def has_sufficient_balance(self, required_margin: float) -> bool:
        self.sync()

        return self.state.available_balance >= required_margin

    def get_available_balance(self) -> float:
        self.sync()
        return self.state.available_balance