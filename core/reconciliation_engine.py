from dataclasses import dataclass

from core.account_state import AccountStateTracker
from core.state_machine import StateMachine
from persistence.event_store import EventStore, create_event


@dataclass
class ReconciliationResult:
    corrected: bool
    details: str


class ReconciliationEngine:
    def __init__(
        self,
        exchange,
        account: AccountStateTracker,
        state_machine: StateMachine,
        event_store: EventStore,
    ):
        self.exchange = exchange
        self.account = account
        self.state_machine = state_machine
        self.event_store = event_store

    # -----------------------------
    # MAIN ENTRY
    # -----------------------------

    def reconcile(self) -> ReconciliationResult:

        corrected_any = False
        details = []

        # 1. SYNC ACCOUNT
        account_state = self.account.sync(force=True)

        # 2. FETCH EXCHANGE POSITIONS
        exchange_positions = self._fetch_positions()

        # 3. COMPARE WITH LOCAL STATE
        local_positions = self.state_machine.positions

        # -----------------------------
        # FIND MISSING POSITIONS
        # -----------------------------

        for symbol, exch_pos in exchange_positions.items():

            if symbol not in local_positions or not local_positions[symbol].is_open:

                # FIX: create synthetic POSITION_OPENED event
                event = create_event(
                    "POSITION_OPENED",
                    {
                        "symbol": symbol,
                        "side": exch_pos["side"],
                        "size": exch_pos["size"],
                        "entry_price": exch_pos["entry_price"],
                    },
                )

                self.event_store.append(event)
                self.state_machine.apply(event)

                corrected_any = True
                details.append(f"Recovered missing position: {symbol}")

        # -----------------------------
        # FIND CLOSED POSITIONS
        # -----------------------------

        for symbol, local_pos in local_positions.items():

            if local_pos.is_open and symbol not in exchange_positions:

                event = create_event(
                    "POSITION_CLOSED",
                    {"symbol": symbol},
                )

                self.event_store.append(event)
                self.state_machine.apply(event)

                corrected_any = True
                details.append(f"Closed ghost position: {symbol}")

        return ReconciliationResult(
            corrected=corrected_any,
            details="; ".join(details) if details else "OK",
        )

    # -----------------------------
    # EXCHANGE ADAPTER
    # -----------------------------

    def _fetch_positions(self):
        try:
            positions = self.exchange.fetch_positions()

            result = {}

            for p in positions:
                if float(p.get("contracts", 0)) > 0:
                    symbol = p["symbol"]

                    result[symbol] = {
                        "symbol": symbol,
                        "side": p.get("side"),
                        "size": float(p.get("contracts", 0)),
                        "entry_price": float(p.get("entryPrice", 0)),
                    }

            return result

        except Exception:
            return {}