from dataclasses import dataclass
from typing import List, Dict


# -----------------------------
# ATTRIBUTION RESULT
# -----------------------------

@dataclass
class PnLAttribution:
    total_pnl: float

    alpha_pnl: float
    execution_pnl: float
    market_pnl: float
    noise_pnl: float


# -----------------------------
# ENGINE
# -----------------------------

class PnLAttributionEngine:
    def __init__(self):
        pass

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def analyze(self, trades: List[Dict]) -> PnLAttribution:

        alpha_pnl = 0.0
        execution_pnl = 0.0
        market_pnl = 0.0
        noise_pnl = 0.0

        for t in trades:

            pnl = t.get("pnl", 0.0)

            alpha = t.get("alpha_edge", 0.0)
            slippage = t.get("slippage", 0.0)
            mid_move = t.get("market_move", 0.0)

            # -----------------------------
            # ALPHA COMPONENT
            # -----------------------------

            alpha_component = pnl * min(1.0, abs(alpha) * 10)

            # -----------------------------
            # EXECUTION COST
            # -----------------------------

            execution_component = -abs(slippage) * abs(t.get("size", 1))

            # -----------------------------
            # MARKET COMPONENT
            # -----------------------------

            market_component = mid_move * t.get("size", 1)

            # -----------------------------
            # RESIDUAL NOISE
            # -----------------------------

            explained = alpha_component + execution_component + market_component
            residual = pnl - explained

            alpha_pnl += alpha_component
            execution_pnl += execution_component
            market_pnl += market_component
            noise_pnl += residual

        total_pnl = alpha_pnl + execution_pnl + market_pnl + noise_pnl

        return PnLAttribution(
            total_pnl=total_pnl,
            alpha_pnl=alpha_pnl,
            execution_pnl=execution_pnl,
            market_pnl=market_pnl,
            noise_pnl=noise_pnl,
        )