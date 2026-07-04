import time
import math
from dataclasses import dataclass
from typing import Optional


# -----------------------------
# FINAL FUSED FEATURE VECTOR
# -----------------------------

@dataclass
class FeatureVectorV2:
    symbol: str

    price: float

    returns_1: float
    returns_10: float

    volatility: float
    volatility_regime: str

    trend_strength: float

    # microstructure inputs
    orderbook_imbalance: float
    trade_imbalance: float
    liquidity_depth: float
    spread: float

    # fused signals
    momentum_score: float
    pressure_score: float
    alpha_context: float

    timestamp: float


# -----------------------------
# FEATURE ENGINE 2.0
# -----------------------------

class FeatureEngineV2:
    def __init__(self, market_engine, micro_engine):
        self.market = market_engine
        self.micro = micro_engine

        self.price_history = {}
        self.max_len = 100

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def build(self, symbol: str) -> Optional[FeatureVectorV2]:

        state = self.market.get_state(symbol)
        if not state:
            return None

        price = state.last_price

        history = self.price_history.setdefault(symbol, [])
        history.append(price)

        if len(history) > self.max_len:
            history.pop(0)

        if len(history) < 20:
            return None

        # -----------------------------
        # BASIC STATS
        # -----------------------------

        returns_1 = self._return(history, 1)
        returns_10 = self._return(history, 10)

        volatility = self._volatility(history)
        regime = self._regime(volatility)

        trend_strength = self._trend(history)

        # -----------------------------
        # MICROSTRUCTURE LAYER
        # -----------------------------

        micro = self.micro.build(symbol, state.__dict__.get("orderbook", {}), [])

        if not micro:
            # fallback empty microstructure
            orderbook_imbalance = 0.0
            trade_imbalance = 0.0
            liquidity_depth = 0.0
            spread = 0.0
        else:
            orderbook_imbalance = micro.orderbook_imbalance
            trade_imbalance = micro.trade_imbalance
            liquidity_depth = micro.liquidity_depth
            spread = micro.spread

        # -----------------------------
        # FUSED SIGNALS
        # -----------------------------

        momentum_score = returns_10 * 100

        pressure_score = (
            orderbook_imbalance * 0.5 +
            trade_imbalance * 0.3
        )

        alpha_context = self._alpha_context(
            volatility,
            pressure_score,
            trend_strength
        )

        return FeatureVectorV2(
            symbol=symbol,
            price=price,
            returns_1=returns_1,
            returns_10=returns_10,
            volatility=volatility,
            volatility_regime=regime,
            trend_strength=trend_strength,
            orderbook_imbalance=orderbook_imbalance,
            trade_imbalance=trade_imbalance,
            liquidity_depth=liquidity_depth,
            spread=spread,
            momentum_score=momentum_score,
            pressure_score=pressure_score,
            alpha_context=alpha_context,
            timestamp=time.time(),
        )

    # -----------------------------
    # STATISTICS
    # -----------------------------

    def _return(self, data, n):
        if len(data) <= n:
            return 0.0
        return (data[-1] - data[-1-n]) / data[-1-n]

    def _volatility(self, data):
        rets = []
        for i in range(1, len(data)):
            rets.append((data[i] - data[i-1]) / data[i-1])

        if not rets:
            return 0.0

        mean = sum(rets) / len(rets)
        var = sum((r - mean) ** 2 for r in rets) / len(rets)

        return math.sqrt(var)

    def _regime(self, vol):
        if vol < 0.001:
            return "LOW"
        elif vol < 0.003:
            return "MID"
        return "HIGH"

    def _trend(self, data):
        n = len(data)
        x_mean = sum(range(n)) / n
        y_mean = sum(data) / n

        num = 0.0
        den = 0.0

        for i in range(n):
            num += (i - x_mean) * (data[i] - y_mean)
            den += (i - x_mean) ** 2

        return num / (den + 1e-9)

    # -----------------------------
    # ALPHA CONTEXT ENGINE
    # -----------------------------

    def _alpha_context(self, volatility, pressure, trend):

        # regime weighting logic
        vol_factor = 1 / (1 + volatility * 100)

        return (
            pressure * 0.5 +
            trend * 0.3 +
            vol_factor * 0.2
        )