import logging
from dataclasses import dataclass


@dataclass
class AlphaResult:
    signal: str
    confidence: float
    reason: str = "OK"


class AlphaEngine:
    """
    Более строгий Alpha Engine.

    Старый вариант:
    - складывал imbalance + spread + volume в один score;
    - volume мог перекрыть плохой spread;
    - сигнал мог появиться в плохой ликвидности.

    Новый вариант:
    - сначала hard filters;
    - потом отдельная логика buy/sell;
    - spread не добавляет score, а блокирует вход;
    - volume не создает сигнал сам по себе;
    - imbalance является главным сигналом, но только при нормальном spread.
    """

    def __init__(
        self,
        max_spread_pct: float = 0.00035,
        buy_imbalance_threshold: float = 0.25,
        sell_imbalance_threshold: float = -0.25,
        min_volume: float = 0.0,
    ):
        self.max_spread_pct = max_spread_pct
        self.buy_imbalance_threshold = buy_imbalance_threshold
        self.sell_imbalance_threshold = sell_imbalance_threshold
        self.min_volume = min_volume

    def evaluate(self, features: dict) -> AlphaResult:
        try:
            price = float(features.get("price") or features.get("mid_price") or 0)
            spread = float(features.get("spread") or 0)
            imbalance = float(features.get("imbalance") or 0)
            volume = float(features.get("volume") or 0)

            if price <= 0:
                return AlphaResult("HOLD", 0.0, "NO_PRICE")

            spread_pct = spread / price if price > 0 else 1.0

            if spread <= 0:
                return AlphaResult("HOLD", 0.0, "INVALID_SPREAD")

            if spread_pct > self.max_spread_pct:
                return AlphaResult(
                    "HOLD",
                    0.0,
                    f"SPREAD_TOO_WIDE:{spread_pct:.6f}",
                )

            if volume < self.min_volume:
                return AlphaResult("HOLD", 0.0, "LOW_VOLUME")

            if imbalance >= self.buy_imbalance_threshold:
                confidence = self._confidence_from_imbalance(
                    imbalance=imbalance,
                    threshold=self.buy_imbalance_threshold,
                )

                return AlphaResult(
                    "BUY",
                    confidence,
                    f"BUY_IMBALANCE:{imbalance:.4f}",
                )

            if imbalance <= self.sell_imbalance_threshold:
                confidence = self._confidence_from_imbalance(
                    imbalance=abs(imbalance),
                    threshold=abs(self.sell_imbalance_threshold),
                )

                return AlphaResult(
                    "SELL",
                    confidence,
                    f"SELL_IMBALANCE:{imbalance:.4f}",
                )

            return AlphaResult("HOLD", 0.0, "NO_EDGE")

        except Exception as e:
            logging.error(f"ALPHA ENGINE ERROR: {e}")
            return AlphaResult("HOLD", 0.0, "ERROR")

    def _confidence_from_imbalance(
        self,
        imbalance: float,
        threshold: float,
    ) -> float:
        excess = max(0.0, imbalance - threshold)
        confidence = 0.65 + min(0.30, excess)

        return min(0.95, confidence)