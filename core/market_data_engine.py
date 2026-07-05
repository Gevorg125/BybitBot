import logging


class MarketDataEngine:
    def __init__(self, exchange):
        self.exchange = exchange

    def get_features(self, symbol: str):
        try:
            ticker = self.exchange.fetch_ticker(symbol)

            price = ticker.get("last")
            bid = ticker.get("bid")
            ask = ticker.get("ask")
            volume = ticker.get("baseVolume")

            if price is None:
                return None

            return {
                "symbol": symbol,
                "price": float(price),
                "bid": float(bid) if bid else 0.0,
                "ask": float(ask) if ask else 0.0,
                "spread": float(ask - bid) if bid and ask else 0.0,
                "volume": float(volume) if volume else 0.0,
            }

        except KeyboardInterrupt:
            raise

        except Exception as e:
            logging.warning(f"{symbol} | MARKET DATA ERROR: {e}")
            return None