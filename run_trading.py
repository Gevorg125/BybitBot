import logging

from config.settings import settings
from exchange.exchange_factory import ExchangeFactory

from core.system_runner import SystemRunner
from core.market_data_engine import MarketDataEngine
from core.microstructure_engine import MicrostructureEngine
from core.alpha_engine import AlphaEngine
from core.risk_engine import RiskEngine
from core.execution_engine import ExecutionEngine


def main():
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    print("====================================")
    print("   BYBIT QUANT TRADING SYSTEM")
    print("====================================")
    print(f"TRADING MODE: {settings.mode}")
    print("====================================")

    exchange = ExchangeFactory.create()

    market_engine = MarketDataEngine(exchange)
    microstructure = MicrostructureEngine(exchange)
    alpha_engine = AlphaEngine()
    risk_engine = RiskEngine()
    execution_engine = ExecutionEngine(exchange)

    system = SystemRunner(
        exchange=exchange,
        market_engine=market_engine,
        microstructure=microstructure,
        alpha_engine=alpha_engine,
        risk_engine=risk_engine,
        execution_engine=execution_engine,
    )

    symbols = [
        "BTC/USDT",
        "ETH/USDT",
    ]

    system.run(symbols)


if __name__ == "__main__":
    main()