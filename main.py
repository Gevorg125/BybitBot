import time

from exchange.bybit_client import create_exchange
from persistence.sqlite_db import SQLiteDB
from persistence.migrations import Migrations
from persistence.event_store import EventStore

from core.account_state import AccountStateTracker
from core.state_machine import StateMachine
from core.risk_engine import RiskEngine, RiskLimits
from core.execution_engine import ExecutionEngine
from core.reconciliation_engine import ReconciliationEngine
from core.orchestrator import Orchestrator


def main():
    print("Starting system...")

    db = SQLiteDB("data/events.db")
    Migrations(db).run()

    exchange = create_exchange()

    event_store = EventStore(db)

    account = AccountStateTracker(exchange)

    state_machine = StateMachine(event_store)

    risk = RiskEngine(RiskLimits(), account)

    execution = ExecutionEngine(exchange, event_store, risk)

    reconciliation = ReconciliationEngine(
        exchange,
        account,
        state_machine,
        event_store,
    )

    orchestrator = Orchestrator(
        exchange,
        db,
        event_store,
        state_machine,
        risk,
        execution,
        reconciliation,
        account,
    )

    orchestrator.start()

    try:
        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        orchestrator.stop()


if __name__ == "__main__":
    main()