import random
from dataclasses import dataclass
from typing import Dict, Any


# -----------------------------
# EXECUTION RESULT
# -----------------------------

@dataclass
class ExecutionResult:
    filled_price: float
    filled_size: float
    slippage: float
    pnl: float


# -----------------------------
# EXECUTION SIMULATOR V2
# -----------------------------

class ExecutionSimulatorV2:
    def __init__(
        self,
        base_slippage=0.0005,
        impact_factor=0.2,
        partial_fill=True,
    ):
        self.base_slippage = base_slippage
        self.impact_factor = impact_factor
        self.partial_fill = partial_fill

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def simulate(self, intent, market_snapshot) -> Dict[str, Any]:

        orderbook = market_snapshot.get("orderbook", {})
        trades = market_snapshot.get("trades", [])

        bids = orderbook.get("bids", [])
        asks = orderbook.get("asks", [])

        if not bids or not asks:
            return {"pnl": 0.0}

        best_bid = bids[0][0]
        best_ask = asks[0][0]
        mid = (best_bid + best_ask) / 2

        side = intent.side
        size = intent.size

        # -----------------------------
        # BASE EXECUTION PRICE
        # -----------------------------

        if side == "buy":
            base_price = best_ask
        else:
            base_price = best_bid

        # -----------------------------
        # LIQUIDITY IMPACT MODEL
        # -----------------------------

        liquidity = sum([b[1] for b in bids[:5]]) + sum([a[1] for a in asks[:5]])

        impact = (size / (liquidity + 1e-9)) * self.impact_factor

        # -----------------------------
        # SLIPPAGE MODEL
        # -----------------------------

        random_noise = random.uniform(-1, 1) * self.base_slippage

        slippage = impact + random_noise

        if side == "buy":
            filled_price = base_price * (1 + abs(slippage))
        else:
            filled_price = base_price * (1 - abs(slippage))

        # -----------------------------
        # PARTIAL FILL MODEL
        # -----------------------------

        if self.partial_fill:
            fill_ratio = min(1.0, liquidity / (size * 10))
            filled_size = size * fill_ratio
        else:
            filled_size = size

        # -----------------------------
        # PnL SIMULATION (simplified mark-to-market)
        # -----------------------------

        exit_price = mid  # assume exit at mid

        if side == "buy":
            pnl = (exit_price - filled_price) * filled_size
        else:
            pnl = (filled_price - exit_price) * filled_size

        return {
            "filled_price": filled_price,
            "filled_size": filled_size,
            "slippage": slippage,
            "pnl": pnl,
        }