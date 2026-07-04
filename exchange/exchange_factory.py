from exchange.bybit_client import BybitClient
from exchange.exchange_config import ExchangeConfig


class ExchangeFactory:
    @staticmethod
    def create():
        config = ExchangeConfig.from_settings()
        client = BybitClient(config)
        return client.raw()

    @staticmethod
    def create_client() -> BybitClient:
        config = ExchangeConfig.from_settings()
        return BybitClient(config)