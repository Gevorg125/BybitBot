import time
import math
from dataclasses import dataclass
from typing import Dict, Optional


# -----------------------------
# FEATURE VECTOR (FINAL OUTPUT)
# -----------------------------

@dataclass
class FeatureVector:
    symbol: str

    price: float

    returns_1: float
    returns_5: float

    volatility: float
    volatility_regime: str  # LOW / MID / HIGH

    momentum: float
    trend_strength: float

    timestamp: float


# -----------------------------
# FEATURE ENGINE
# -----------------------------

class FeatureEngine:
    def __init__(self, market_data_engine):
        self.market = market_data_engine

        # memory buffers
        self.price_history: Dict[str, list] = {}

        self.max_len = 50

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def build_features(self, symbol: str) -> Optional[FeatureVector]:
        state = self.market.get_state(symbol)

        if not state or not state.last_price:
            return None

        price = state.last_price

        history = self.price_history.setdefault(symbol, [])
        history.append(price)

        if len(history) > self.max_len:
            history.pop(0)

        if len(history) < 10:
            return None

        # -----------------------------
        # RETURNS
        # -----------------------------

        returns_1 = self._return(history, 1)
        returns_5 = self._return(history, 5)

        # -----------------------------
        # VOLATILITY
        # -----------------------------

        volatility = self._volatility(history)
        regime = self._volatility_regime(volatility)

        # -----------------------------
        # MOMENTUM
        # -----------------------------

        momentum = returns_5

        # -----------------------------
        # TREND STRENGTH
        # -----------------------------

        trend_strength = self._trend_strength(history)

        return FeatureVector(
            symbol=symbol,
            price=price,
            returns_1=returns_1,
            returns_5=returns_5,
            volatility=volatility,
            volatility_regime=regime,
            momentum=momentum,
            trend_strength=trend_strength,
            timestamp=time.time(),
        )

    # -----------------------------
    # FEATURES
    # -----------------------------

    def _return(self, data, n):
        if len(data) <= n:
            return 0.0
        return (data[-1] - data[-1 - n]) / data[-1 - n]

    def _volatility(self, data):
        returns = []

        for i in range(1, len(data)):
            r = (data[i] - data[i - 1]) / data[i - 1]
            returns.append(r)

        if not returns:
            return 0.0

        mean = sum(returns) / len(returns)
        var = sum((r - mean) ** 2 for r in returns) / len(returns)

        return math.sqrt(var)

    def _volatility_regime(self, vol):
        if vol < 0.001:
            return "LOW"
        elif vol < 0.003:
            return "MID"
        else:
            return "HIGH"

    def _trend_strength(self, data):
        """
        simplified linear trend strength
        """

        n = len(data)
        if n < 5:
            return 0.0

        x_mean = sum(range(n)) / n
        y_mean = sum(data) / n

        num = 0.0
        den = 0.0

        for i in range(n):
            num += (i - x_mean) * (data[i] - y_mean)
            den += (i - x_mean) ** 2

        if den == 0:
            return 0.0

        slope = num / den

        return slope