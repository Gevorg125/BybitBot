import logging


class MarketDataEngine:

    def __init__(self, exchange):
        self.exchange = exchange

    def get_features(self, symbol: str):
        """
        Returns normalized market features for alpha
        """

        try:
            ticker = self.exchange.fetch_ticker(symbol)

            price = ticker.get("last")
            bid = ticker.get("bid")
            ask = ticker.get("ask")
            volume = ticker.get("baseVolume")

            if price is None:
                raise ValueError("No price data")

            features = {
                "symbol": symbol,
                "price": price,
                "bid": bid,
                "ask": ask,
                "spread": (ask - bid) if bid and ask else 0,
                "volume": volume,
            }

            return features

        except Exception as e:
            logging.error(f"MARKET DATA ERROR {symbol}: {e}")
            return None