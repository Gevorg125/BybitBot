from dataclasses import dataclass
from typing import Dict, List, Any


# -----------------------------
# RESULT
# -----------------------------

@dataclass
class WalkForwardResult:
    avg_pnl: float
    stability_score: float
    runs: int


# -----------------------------
# WALK-FORWARD ENGINE
# -----------------------------

class WalkForwardEngine:
    def __init__(
        self,
        backtest_engine,
        train_window: int = 200,
        test_window: int = 50,
        step: int = 50,
    ):
        self.backtest = backtest_engine
        self.train_window = train_window
        self.test_window = test_window
        self.step = step

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def run(self, historical_data: Dict[str, List[dict]]) -> WalkForwardResult:

        results = []
        pnls = []

        min_len = min(len(v) for v in historical_data.values())

        start = 0

        while start + self.train_window + self.test_window < min_len:

            train_end = start + self.train_window
            test_end = train_end + self.test_window

            train_data = self._slice(historical_data, start, train_end)
            test_data = self._slice(historical_data, train_end, test_end)

            # -----------------------------
            # "TRAIN PHASE" (simplified)
            # -----------------------------

            # In real systems: optimize parameters here
            # For now: just reuse system as-is

            # -----------------------------
            # TEST PHASE
            # -----------------------------

            result = self.backtest.run(test_data)

            pnls.append(result.total_pnl)
            results.append(result)

            start += self.step

        # -----------------------------
        # STABILITY METRIC
        # -----------------------------

        avg_pnl = sum(pnls) / len(pnls) if pnls else 0.0

        stability_score = self._stability(pnls)

        return WalkForwardResult(
            avg_pnl=avg_pnl,
            stability_score=stability_score,
            runs=len(results),
        )

    # -----------------------------
    # STABILITY MEASURE
    # -----------------------------

    def _stability(self, pnls: List[float]) -> float:

        if not pnls:
            return 0.0

        mean = sum(pnls) / len(pnls)
        var = sum((p - mean) ** 2 for p in pnls) / len(pnls)

        if var == 0:
            return 1.0

        # normalized stability (higher = better)
        return max(0.0, 1 - (var / (abs(mean) + 1e-9)))

    # -----------------------------
    # SLICE HELPERS
    # -----------------------------

    def _slice(self, data, start, end):

        sliced = {}

        for symbol, rows in data.items():
            sliced[symbol] = [
                r for r in rows
                if start <= r["timestamp"] < end
            ]

        return sliced