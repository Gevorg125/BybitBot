import logging
import time
from typing import Iterable


class ExchangeSetup:
    """
    Подготовка биржи перед длительным запуском.

    Делает:
    - проверку доступности Bybit;
    - проверку рассинхронизации времени;
    - проверку наличия нужных futures symbols;
    - принудительную установку плеча;
    - проверку, что бот работает именно с perpetual futures.
    """

    def __init__(
        self,
        exchange,
        symbols: Iterable[str],
        leverage: int = 1,
        max_time_drift_ms: int = 1500,
    ):
        self.exchange = exchange
        self.symbols = list(symbols)
        self.leverage = leverage
        self.max_time_drift_ms = max_time_drift_ms

    def run(self):
        logging.info("EXCHANGE SETUP STARTED")

        self._check_exchange_connection()
        self._check_time_drift()
        self._validate_symbols()
        self._set_leverage_for_symbols()

        logging.info("EXCHANGE SETUP FINISHED")

    def _check_exchange_connection(self):
        try:
            server_time = self.exchange.fetch_time()

            if not server_time:
                raise RuntimeError("Bybit did not return server time")

            logging.info(f"BYBIT CONNECTION OK | server_time={server_time}")

        except Exception as e:
            raise RuntimeError(f"Bybit connection check failed: {e}") from e

    def _check_time_drift(self):
        """
        Проверяет разницу между локальным временем компьютера и временем Bybit.

        Важно:
        Если drift слишком большой, на VPS нужно включать NTP/chrony.
        На Windows нужно включить автоматическую синхронизацию времени.
        """

        try:
            local_time_ms = int(time.time() * 1000)
            server_time_ms = int(self.exchange.fetch_time())

            drift_ms = abs(local_time_ms - server_time_ms)

            logging.info(
                f"TIME DRIFT CHECK | local={local_time_ms} | "
                f"bybit={server_time_ms} | drift_ms={drift_ms}"
            )

            if drift_ms > self.max_time_drift_ms:
                logging.warning(
                    f"TIME DRIFT TOO HIGH | drift_ms={drift_ms} | "
                    f"max_allowed={self.max_time_drift_ms}. "
                    f"Enable NTP/time synchronization before long run."
                )

        except Exception as e:
            logging.warning(f"TIME DRIFT CHECK FAILED | error={e}")

    def _validate_symbols(self):
        markets = self.exchange.markets or {}

        for symbol in self.symbols:
            if symbol not in markets:
                raise RuntimeError(
                    f"Symbol not found in exchange markets: {symbol}"
                )

            market = markets[symbol]

            is_swap = bool(market.get("swap"))
            is_linear = bool(market.get("linear"))
            contract = bool(market.get("contract"))

            logging.info(
                f"SYMBOL CHECK | {symbol} | "
                f"swap={is_swap} | linear={is_linear} | contract={contract}"
            )

            if not is_swap or not is_linear or not contract:
                raise RuntimeError(
                    f"Symbol is not USDT linear perpetual futures: {symbol}"
                )

    def _set_leverage_for_symbols(self):
        for symbol in self.symbols:
            self._set_leverage(symbol)

    def _set_leverage(self, symbol: str):
        try:
            logging.info(
                f"{symbol} | SET LEVERAGE START | leverage={self.leverage}"
            )

            self.exchange.set_leverage(
                leverage=self.leverage,
                symbol=symbol,
                params={
                    "buyLeverage": str(self.leverage),
                    "sellLeverage": str(self.leverage),
                },
            )

            logging.info(
                f"{symbol} | SET LEVERAGE OK | leverage={self.leverage}"
            )

        except Exception as e:
            message = str(e)

            harmless_messages = [
                "leverage not modified",
                "not modified",
                "same leverage",
            ]

            if any(text.lower() in message.lower() for text in harmless_messages):
                logging.info(
                    f"{symbol} | LEVERAGE ALREADY SET | leverage={self.leverage}"
                )
                return

            logging.warning(
                f"{symbol} | SET LEVERAGE FAILED | error={e}"
            )