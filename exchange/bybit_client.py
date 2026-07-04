import logging
from typing import Any

import ccxt

from exchange.exchange_config import ExchangeConfig
from exchange.exchange_modes import TradingMode


logger = logging.getLogger(__name__)


class BybitClient:
    def __init__(self, config: ExchangeConfig):
        self.config = config
        self.exchange = self._create_exchange()

    def _create_exchange(self):
        exchange = ccxt.bybit({
            "apiKey": self.config.api_key,
            "secret": self.config.api_secret,
            "enableRateLimit": self.config.enable_rate_limit,
            "options": {
                "defaultType": self.config.default_type,
                "defaultSubType": self.config.default_sub_type,
                "recvWindow": self.config.recv_window,
            },
        })

        if self.config.mode == TradingMode.TESTNET:
            exchange.set_sandbox_mode(True)
            logger.info("Bybit exchange mode: TESTNET")

        elif self.config.mode == TradingMode.DEMO:
            if hasattr(exchange, "enable_demo_trading"):
                exchange.enable_demo_trading(True)
            elif hasattr(exchange, "enableDemoTrading"):
                exchange.enableDemoTrading(True)
            else:
                raise RuntimeError(
                    "Current ccxt version does not support Bybit demo trading."
                )

            logger.info("Bybit exchange mode: DEMO")

        elif self.config.mode == TradingMode.LIVE:
            logger.warning("Bybit exchange mode: LIVE")
            logger.warning("REAL MONEY MODE ENABLED")

        exchange.load_markets()

        return exchange

    def raw(self):
        return self.exchange

    def fetch_balance(self) -> dict[str, Any]:
        return self.exchange.fetch_balance()

    def fetch_positions(self) -> list[dict[str, Any]]:
        try:
            return self.exchange.fetch_positions()
        except Exception as e:
            logger.warning(f"Could not fetch positions: {e}")
            return []

    def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        try:
            return self.exchange.fetch_open_orders(symbol)
        except Exception as e:
            logger.warning(f"Could not fetch open orders: {e}")
            return []

    def fetch_closed_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        try:
            return self.exchange.fetch_closed_orders(symbol)
        except Exception as e:
            logger.warning(f"Could not fetch closed orders: {e}")
            return []

    def fetch_time(self) -> int:
        return self.exchange.fetch_time()

    def fetch_ticker(self, symbol: str) -> dict[str, Any]:
        return self.exchange.fetch_ticker(symbol)

    def fetch_order_book(self, symbol: str, limit: int = 20) -> dict[str, Any]:
        return self.exchange.fetch_order_book(symbol, limit=limit)

    def create_market_order(
        self,
        symbol: str,
        side: str,
        amount: float,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return self.exchange.create_order(
            symbol=symbol,
            type="market",
            side=side.lower(),
            amount=amount,
            params=params or {},
        )


def create_exchange():
    config = ExchangeConfig.from_settings()
    client = BybitClient(config)
    return client.raw()


def get_balance(exchange):
    return exchange.fetch_balance()


def get_positions(exchange):
    try:
        return exchange.fetch_positions()
    except Exception as e:
        logger.warning(f"Could not fetch positions: {e}")
        return []


def get_open_orders(exchange, symbol: str | None = None):
    try:
        return exchange.fetch_open_orders(symbol)
    except Exception as e:
        logger.warning(f"Could not fetch open orders: {e}")
        return []


def get_closed_orders(exchange, symbol: str | None = None):
    try:
        return exchange.fetch_closed_orders(symbol)
    except Exception as e:
        logger.warning(f"Could not fetch closed orders: {e}")
        return []


def get_server_time(exchange):
    return exchange.fetch_time()