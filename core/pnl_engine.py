from dataclasses import dataclass
from typing import Dict, Any


@dataclass
class PnLState:
    realized_pnl: float = 0.0
    unrealized_pnl: float = 0.0
    total_pnl: float = 0.0
    fees: float = 0.0


class PnLEngine:
    def __init__(self, exchange, state_machine, account_tracker):
        self.exchange = exchange
        self.state_machine = state_machine
        self.account_tracker = account_tracker

        self.state = PnLState()

    # -----------------------------
    # MAIN UPDATE
    # -----------------------------

    def update(self):
        """
        Sync PnL from:
        - open positions (unrealized)
        - trade history (realized)
        """

        positions = self._fetch_positions()

        self.state.unrealized_pnl = self._calc_unrealized(positions)

        self.state.realized_pnl = self._calc_realized()

        self.state.total_pnl = (
            self.state.realized_pnl
            + self.state.unrealized_pnl
            - self.state.fees
        )

        return self.state

    # -----------------------------
    # REALIZED PnL
    # -----------------------------

    def _calc_realized(self) -> float:
        """
        Simplified: uses closed trades from exchange
        """

        try:
            trades = self.exchange.fetch_my_trades()

            pnl = 0.0

            for t in trades:
                cost = float(t.get("cost", 0))
                fee = float(t.get("fee", {}).get("cost", 0))

                # simplified approximation
                pnl += cost - fee

                self.state.fees += fee

            return pnl

        except Exception:
            return self.state.realized_pnl

    # -----------------------------
    # UNREALIZED PnL
    # -----------------------------

    def _calc_unrealized(self, positions: Dict[str, Any]) -> float:
        pnl = 0.0

        for symbol, pos in positions.items():
            size = float(pos.get("size", 0))
            entry = float(pos.get("entry_price", 0))
            mark = float(pos.get("mark_price", entry))

            side = pos.get("side")

            if side == "long":
                pnl += (mark - entry) * size
            elif side == "short":
                pnl += (entry - mark) * size

        return pnl

    # -----------------------------
    # FETCH POSITIONS
    # -----------------------------

    def _fetch_positions(self):
        try:
            raw = self.exchange.fetch_positions()

            result = {}

            for p in raw:
                size = float(p.get("contracts", 0))

                if size == 0:
                    continue

                symbol = p["symbol"]

                result[symbol] = {
                    "symbol": symbol,
                    "side": p.get("side"),
                    "size": size,
                    "entry_price": float(p.get("entryPrice", 0)),
                    "mark_price": float(p.get("markPrice", 0)),
                }

            return result

        except Exception:
            return {}