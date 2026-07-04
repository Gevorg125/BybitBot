import math
from dataclasses import dataclass
from typing import Optional


# -----------------------------
# FINAL TRADE INTENT (ENHANCED)
# -----------------------------

@dataclass
class PositionIntent:
    symbol: str
    side: str
    size: float

    leverage: float
    expected_risk: float

    confidence: float
    regime: str


# -----------------------------
# PORTFOLIO ENGINE
# -----------------------------

class PortfolioEngine:
    def __init__(self, base_risk: float = 0.01, max_leverage: float = 5.0):
        self.base_risk = base_risk
        self.max_leverage = max_leverage

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def build_position(
        self,
        feature_vector,
        signal: str,          # buy / sell / None
        confidence: float,
    ) -> Optional[PositionIntent]:

        if not feature_vector or signal is None:
            return None

        # -----------------------------
        # 1. REGIME ADJUSTMENT
        # -----------------------------

        regime_multiplier = self._regime_multiplier(feature_vector.volatility_regime)

        # -----------------------------
        # 2. VOLATILITY SCALING
        # -----------------------------

        vol = max(feature_vector.volatility, 0.0001)
        vol_scaling = 1 / (vol * 100)

        # -----------------------------
        # 3. CONFIDENCE SCALING
        # -----------------------------

        confidence = max(0.0, min(confidence, 1.0))

        # -----------------------------
        # 4. BASE SIZE CALCULATION
        # -----------------------------

        base_size = self.base_risk * confidence * vol_scaling * regime_multiplier

        # clamp extreme values
        base_size = min(base_size, 0.05)

        # -----------------------------
        # 5. LEVERAGE MODEL
        # -----------------------------

        leverage = self._leverage(feature_vector.volatility_regime)

        # -----------------------------
        # 6. FINAL SIZE
        # -----------------------------

        final_size = base_size * leverage

        return PositionIntent(
            symbol=feature_vector.symbol,
            side=signal,
            size=round(final_size, 6),
            leverage=leverage,
            expected_risk=base_size,
            confidence=confidence,
            regime=feature_vector.volatility_regime,
        )

    # -----------------------------
    # REGIME MULTIPLIER
    # -----------------------------

    def _regime_multiplier(self, regime: str) -> float:
        if regime == "LOW":
            return 1.2
        elif regime == "MID":
            return 1.0
        else:
            return 0.6  # reduce size in high volatility

    # -----------------------------
    # LEVERAGE MODEL
    # -----------------------------

    def _leverage(self, regime: str) -> float:
        if regime == "LOW":
            return 4.0
        elif regime == "MID":
            return 3.0
        else:
            return 1.5