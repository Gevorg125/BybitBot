import time
import logging

from core.types import AccountState
from core.position_guard import PositionGuard


class SystemRunner:

    def __init__(
        self,
        exchange,
        market_engine,
        microstructure,
        alpha_engine,
        risk_engine,
        execution_engine,
    ):
        self.exchange = exchange
        self.market_data = market_engine
        self.microstructure = microstructure
        self.alpha_engine = alpha_engine
        self.risk_engine = risk_engine
        self.execution_engine = execution_engine

        self.position_guard = PositionGuard()

        logging.basicConfig(level=logging.INFO)

    def run(self, symbols):

        logging.info("SYSTEM STARTED (CONTROLLED EXECUTION STACK)")

        while True:

            try:
                balance = self.exchange.fetch_balance()

                equity = (
                    balance.get("total", {}).get("USDT")
                    or balance.get("USDT")
                    or balance.get("info", {}).get("result", {}).get("USDT")
                    or 0
                )

                account_state = AccountState(float(equity))

                logging.info(f"EQUITY: {account_state.equity}")

                for symbol in symbols:

                    m = self.market_data.get_features(symbol)
                    micro = self.microstructure.get_orderbook_features(symbol)

                    if not m or not micro:
                        continue

                    features = {**m, **micro}

                    # RISK CHECK
                    if self.risk_engine:
                        if not self.risk_engine.can_trade(account_state):
                            logging.warning(f"{symbol} | BLOCKED BY RISK")
                            continue

                    # ALPHA
                    result = self.alpha_engine.evaluate(features)

                    signal = result.signal
                    conf = result.confidence

                    logging.info(f"{symbol} | {signal} | {conf:.2f}")

                    # EXECUTION + POSITION GUARD
                    if signal != "HOLD" and conf > 0.65:

                        side = signal.lower()

                        if self.position_guard.can_enter(symbol, side):

                            intent = {
                                "symbol": symbol,
                                "side": side,
                                "size": 0.001,
                                "type": "market",
                            }

                            self.execution_engine.execute(intent)
                            self.position_guard.register_trade(symbol, side)

                time.sleep(2)

            except Exception as e:
                logging.error(f"FATAL ERROR: {e}")
                break