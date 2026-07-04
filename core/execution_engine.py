import logging


class ExecutionEngine:

    def __init__(self, exchange):
        self.exchange = exchange

    def execute(self, intent: dict):

        try:
            symbol = intent["symbol"]
            side = intent["side"]
            size = intent["size"]

            order = self.exchange.create_order(
                symbol=symbol,
                type="market",
                side=side,
                amount=size,
            )

            logging.info(f"ORDER SENT: {order}")

            return order

        except Exception as e:
            logging.error(f"EXECUTION ERROR: {e}")
            return None