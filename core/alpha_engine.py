import logging


class AlphaEngine:

    def __init__(self):
        pass

    def evaluate(self, features: dict):

        try:
            price = features.get("price", 0)
            spread = features.get("spread", 0)
            imbalance = features.get("imbalance", 0)
            volume = features.get("volume", 0)

            # -----------------------------
            # SIGNAL LOGIC (ORDERFLOW EDGE)
            # -----------------------------

            score = 0.0

            # 1. Orderbook imbalance (главный сигнал)
            if imbalance > 0.2:
                score += 1
            elif imbalance < -0.2:
                score -= 1

            # 2. Spread filter (ликвидность)
            if spread > 0:
                if spread < price * 0.0005:
                    score += 0.2
                else:
                    score -= 0.2

            # 3. Volume confirmation
            if volume and volume > 0:
                score += 0.1

            # -----------------------------
            # DECISION LOGIC
            # -----------------------------

            if score >= 0.8:
                return AlphaResult("BUY", min(0.95, score / 1.5))

            elif score <= -0.8:
                return AlphaResult("SELL", min(0.95, abs(score) / 1.5))

            else:
                return AlphaResult("HOLD", 0.0)

        except Exception as e:
            logging.error(f"ALPHA ENGINE ERROR: {e}")
            return AlphaResult("HOLD", 0.0)


class AlphaResult:

    def __init__(self, signal, confidence):
        self.signal = signal
        self.confidence = confidence