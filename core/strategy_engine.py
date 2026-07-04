import time
from typing import List

from dataclasses import dataclass


# -----------------------------
# SIGNAL MODEL
# -----------------------------

@dataclass
class Signal:
    symbol: str
    side: str          # buy / sell
    strength: float    # 0..1
    reason: str


# -----------------------------
# STRATEGY ENGINE
# -----------------------------

class StrategyEngine:
    def __init__(self, market_data_engine, event_store):
        self.market = market_data_engine
        self.event_store = event_store

        # memory for simple momentum
        self.last_price = {}

    # -----------------------------
    # MAIN LOOP ENTRY
    # -----------------------------

    def evaluate(self):
        """
        Called by orchestrator every cycle
        """

        signals = []

        for symbol, state in self.market.get_all().items():

            if not state or not state.last_price:
                continue

            price = state.last_price

            # -----------------------------
            # SIMPLE MOMENTUM MODEL (REAL BASELINE)
            # -----------------------------

            prev = self.last_price.get(symbol)

            if prev is None:
                self.last_price[symbol] = price
                continue

            change = (price - prev) / prev

            self.last_price[symbol] = price

            # -----------------------------
            # SIGNAL GENERATION LOGIC
            # -----------------------------

            if change > 0.0015:
                signals.append(
                    Signal(
                        symbol=symbol,
                        side="buy",
                        strength=min(abs(change) * 1000, 1.0),
                        reason="momentum_up",
                    )
                )

            elif change < -0.0015:
                signals.append(
                    Signal(
                        symbol=symbol,
                        side="sell",
                        strength=min(abs(change) * 1000, 1.0),
                        reason="momentum_down",
                    )
                )

        # -----------------------------
        # CONVERT SIGNALS → ORDER INTENTS
        # -----------------------------

        self._emit_intents(signals)

    # -----------------------------
    # INTENT GENERATION
    # -----------------------------

    def _emit_intents(self, signals: List[Signal]):
        for signal in signals:

            size = self._position_size(signal.strength)

            intent = {
                "symbol": signal.symbol,
                "side": signal.side,
                "size": size,
                "reason": signal.reason,
                "timestamp": time.time(),
            }

            self.event_store.add_event(
                event_type="ORDER_INTENT",
                payload=intent,
            )

    # -----------------------------
    # POSITION SIZING (RISK-AWARE)
    # -----------------------------

    def _position_size(self, strength: float) -> float:
        """
        Simple risk scaling model
        """

        base_size = 0.01  # BTC equivalent micro size

        return base_size * (0.5 + strength)