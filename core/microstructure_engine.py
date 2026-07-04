import logging


class MicrostructureEngine:

    def __init__(self, exchange):
        self.exchange = exchange

    def get_orderbook_features(self, symbol: str):

        try:
            orderbook = self.exchange.fetch_order_book(symbol, limit=20)

            bids = orderbook.get("bids", [])
            asks = orderbook.get("asks", [])

            if not bids or not asks:
                return None

            # -----------------------------
            # LIQUIDITY CALCULATION
            # -----------------------------
            bid_volume = sum([b[1] for b in bids[:10]])
            ask_volume = sum([a[1] for a in asks[:10]])

            total = bid_volume + ask_volume

            if total == 0:
                imbalance = 0
            else:
                imbalance = (bid_volume - ask_volume) / total

            best_bid = bids[0][0]
            best_ask = asks[0][0]

            spread = best_ask - best_bid

            features = {
                "imbalance": imbalance,
                "bid_volume": bid_volume,
                "ask_volume": ask_volume,
                "spread": spread,
                "mid_price": (best_bid + best_ask) / 2,
            }

            return features

        except Exception as e:
            logging.error(f"MICROSTRUCTURE ERROR {symbol}: {e}")
            return None