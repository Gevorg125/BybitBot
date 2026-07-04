import copy
import random
from dataclasses import dataclass
from typing import Dict, Any, List


# -----------------------------
# RESULT
# -----------------------------

@dataclass
class OptimizationResult:
    best_score: float
    best_params: dict
    runs: int


# -----------------------------
# STRATEGY OPTIMIZER
# -----------------------------

class StrategyOptimizer:
    def __init__(self, backtest_engine):
        self.backtest = backtest_engine

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def run(self, base_params: dict, historical_data: Dict[str, List[dict]], iterations: int = 20):

        best_score = float("-inf")
        best_params = base_params
        runs = 0

        for i in range(iterations):

            params = self._mutate(base_params)

            # inject params into system (monkey-style config)
            self._apply_params(params)

            result = self.backtest.run(historical_data)

            score = self._score(result)

            if score > best_score:
                best_score = score
                best_params = copy.deepcopy(params)

            runs += 1

        return OptimizationResult(
            best_score=best_score,
            best_params=best_params,
            runs=runs,
        )

    # -----------------------------
    # PARAM MUTATION (core idea)
    # -----------------------------

    def _mutate(self, base):

        params = copy.deepcopy(base)

        # small controlled randomness (quant-style perturbation)
        params["alpha_weight"] = base.get("alpha_weight", 0.3) * random.uniform(0.8, 1.2)
        params["pressure_weight"] = base.get("pressure_weight", 0.3) * random.uniform(0.8, 1.2)
        params["trend_weight"] = base.get("trend_weight", 0.2) * random.uniform(0.8, 1.2)

        params["min_confidence"] = base.get("min_confidence", 0.55) * random.uniform(0.9, 1.1)

        return params

    # -----------------------------
    # PARAM INJECTION
    # -----------------------------

    def _apply_params(self, params: dict):
        """
        In real system:
        - update alpha engine weights
        - update thresholds
        - update portfolio sizing rules
        """

        # placeholder (depends on your wiring)
        pass

    # -----------------------------
    # SCORING FUNCTION
    # -----------------------------

    def _score(self, result):

        # real quant scoring (not just pnl)
        pnl = result.total_pnl
        dd = result.max_drawdown
        trades = result.trades

        if trades < 10:
            return float("-inf")

        # penalize risk heavily
        return pnl - (dd * 1000)