from exchange.bybit_client import create_exchange
from persistence.sqlite_db import SQLiteDB
from persistence.migrations import Migrations
from persistence.event_store import EventStore
from core.risk_engine import RiskEngine, RiskLimits
from core.execution_engine import ExecutionEngine


def main():
    db = SQLiteDB("data/events.db")
    Migrations(db).run()

    event_store = EventStore(db)

    exchange = create_exchange()

    risk = RiskEngine(RiskLimits())

    engine = ExecutionEngine(exchange, event_store, risk)

    result = engine.execute_market_order(
        symbol="BTC/USDT",
        side="buy",
        size=0.001,
    )

    print("Success:", result.success)
    print("Order ID:", result.order_id)
    print("Reason:", result.reason)


if __name__ == "__main__":
    main()