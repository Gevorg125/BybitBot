import time
from dataclasses import dataclass
from typing import List, Dict, Optional


@dataclass
class LedgerEntry:
    timestamp: float
    type: str  # TRADE, FEE, FUNDING, ADJUSTMENT

    symbol: Optional[str]
    amount: float

    meta: Dict


class PortfolioAccountingEngine:
    def __init__(self):
        self.ledger: List[LedgerEntry] = []

    # -----------------------------
    # EXECUTION INTEGRATION (NEW)
    # -----------------------------

    def record_trade(self, symbol: str, pnl: float, meta: Dict = None):
        self._add("TRADE", symbol, pnl, meta or {})

    def record_fee(self, symbol: str, fee: float, meta: Dict = None):
        self._add("FEE", symbol, -abs(fee), meta or {})

    def record_funding(self, symbol: str, funding: float, meta: Dict = None):
        self._add("FUNDING", symbol, funding, meta or {})

    def record_adjustment(self, symbol: str, amount: float, meta: Dict = None):
        self._add("ADJUSTMENT", symbol, amount, meta or {})

    # -----------------------------
    # CORE ADD
    # -----------------------------

    def _add(self, entry_type: str, symbol: str, amount: float, meta: Dict):
        self.ledger.append(
            LedgerEntry(
                timestamp=time.time(),
                type=entry_type,
                symbol=symbol,
                amount=amount,
                meta=meta,
            )
        )

    # -----------------------------
    # PnL DERIVATION (ONLY SOURCE OF TRUTH)
    # -----------------------------

    def get_realized_pnl(self) -> float:
        return sum(e.amount for e in self.ledger if e.type == "TRADE")

    def get_fees(self) -> float:
        return sum(e.amount for e in self.ledger if e.type == "FEE")

    def get_funding(self) -> float:
        return sum(e.amount for e in self.ledger if e.type == "FUNDING")

    def get_total_pnl(self) -> float:
        return sum(e.amount for e in self.ledger)

    def snapshot(self):
        return {
            "realized_pnl": self.get_realized_pnl(),
            "fees": self.get_fees(),
            "funding": self.get_funding(),
            "total_pnl": self.get_total_pnl(),
            "entries": len(self.ledger),
        }