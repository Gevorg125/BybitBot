import time
from dataclasses import dataclass
from typing import List, Dict, Any


# -----------------------------
# BACKTEST RESULT
# -----------------------------

@dataclass
class BacktestResult:
    total_pnl: float
    win_rate: float
    trades: int
    max_drawdown: float


# -----------------------------
# BACKTEST ENGINE
# -----------------------------

class BacktestEngine:
    def __init__(
        self,
        micro_engine,
        feature_engine,
        alpha_engine,
        portfolio_engine,
        risk_engine,
        execution_simulator,
    ):
        self.micro = micro_engine
        self.feature = feature_engine
        self.alpha = alpha_engine
        self.portfolio = portfolio_engine
        self.risk = risk_engine
        self.execution = execution_simulator

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def run(self, historical_data: Dict[str, List[dict]]) -> BacktestResult:

        pnl_curve = []
        trades = []

        equity = 500.0
        peak = equity
        max_dd = 0.0

        # -----------------------------
        # TIME REPLAY LOOP
        # -----------------------------

        timestamps = sorted(
            set(
                t["timestamp"]
                for symbol_data in historical_data.values()
                for t in symbol_data
            )
        )

        for ts in timestamps:

            account_state = {
                "equity": equity,
                "open_positions": len(trades),
                "daily_pnl": sum(t.get("pnl", 0) for t in trades),
            }

            if not self.risk.can_trade(self._wrap_state(account_state)):
                continue

            for symbol, data in historical_data.items():

                snapshot = self._get_snapshot(data, ts)
                if not snapshot:
                    continue

                # -----------------------------
                # MICROSTRUCTURE
                # -----------------------------

                micro = self.micro.build(symbol, snapshot["orderbook"], snapshot["trades"])

                # -----------------------------
                # FEATURE ENGINE
                # -----------------------------

                fv = self.feature.build(symbol)

                if not fv:
                    continue

                # -----------------------------
                # ALPHA ENGINE
                # -----------------------------

                alpha = self.alpha.evaluate(fv)

                if alpha.signal is None:
                    continue

                # -----------------------------
                # PORTFOLIO
                # -----------------------------

                intent = self.portfolio.build_position(
                    feature_vector=fv,
                    signal=alpha.signal,
                    confidence=alpha.confidence,
                )

                if not intent:
                    continue

                # -----------------------------
                # EXECUTION SIMULATION
                # -----------------------------

                result = self.execution.simulate(intent, snapshot)

                pnl = result.get("pnl", 0.0)
                equity += pnl

                trades.append({
                    "symbol": symbol,
                    "pnl": pnl,
                    "timestamp": ts,
                })

                peak = max(peak, equity)
                drawdown = (peak - equity) / peak
                max_dd = max(max_dd, drawdown)

            pnl_curve.append(equity)

        # -----------------------------
        # METRICS
        # -----------------------------

        wins = len([t for t in trades if t["pnl"] > 0])
        win_rate = wins / len(trades) if trades else 0.0

        return BacktestResult(
            total_pnl=equity - 500.0,
            win_rate=win_rate,
            trades=len(trades),
            max_drawdown=max_dd,
        )

    # -----------------------------
    # HELPERS
    # -----------------------------

    def _get_snapshot(self, data, ts):
        for d in data:
            if d["timestamp"] == ts:
                return d
        return None

    def _wrap_state(self, account_state):
        class S:
            pass

        s = S()
        s.equity = account_state["equity"]
        s.open_positions = account_state["open_positions"]
        s.daily_pnl = account_state["daily_pnl"]
        return s