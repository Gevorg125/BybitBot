from dataclasses import dataclass, field
from typing import Dict, Optional

from persistence.event_store import EventStore


# -----------------------------
# POSITION MODEL
# -----------------------------

@dataclass
class Position:
    symbol: str
    side: str  # buy / sell
    size: float = 0.0
    entry_price: float = 0.0
    is_open: bool = False


# -----------------------------
# STATE MACHINE
# -----------------------------

@dataclass
class StateMachine:
    event_store: EventStore
    positions: Dict[str, Position] = field(default_factory=dict)

    # -------------------------
    # REBUILD STATE
    # -------------------------

    def rebuild(self):
        events = self.event_store.get_all()

        for event in events:
            self.apply(event)

    # -------------------------
    # APPLY EVENT
    # -------------------------

    def apply(self, event):
        if event.event_type == "ORDER_CREATED":
            self._on_order_created(event)

        elif event.event_type == "POSITION_OPENED":
            self._on_position_opened(event)

        elif event.event_type == "POSITION_CLOSED":
            self._on_position_closed(event)

    # -------------------------
    # EVENT HANDLERS
    # -------------------------

    def _on_order_created(self, event):
        # пока просто логика-заглушка
        pass

    def _on_position_opened(self, event):
        data = event.payload

        symbol = data["symbol"]

        self.positions[symbol] = Position(
            symbol=symbol,
            side=data.get("side", "buy"),
            size=data.get("size", 0.0),
            entry_price=data.get("entry_price", 0.0),
            is_open=True,
        )

    def _on_position_closed(self, event):
        symbol = event.payload["symbol"]

        if symbol in self.positions:
            self.positions[symbol].is_open = False
            self.positions[symbol].size = 0.0