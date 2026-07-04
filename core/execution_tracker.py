from dataclasses import dataclass, field
from typing import Dict, Optional
import time


@dataclass
class ExecutionRecord:
    intent_id: str
    symbol: str
    side: str
    size: float

    status: str = "INTENT"
    exchange_order_id: Optional[str] = None

    created_at: float = field(default_factory=lambda: time.time())


class ExecutionTracker:
    def __init__(self):
        # intent_id → ExecutionRecord
        self.records: Dict[str, ExecutionRecord] = {}

    # -----------------------------
    # REGISTER INTENT
    # -----------------------------

    def register_intent(self, intent_id: str, symbol: str, side: str, size: float):
        if intent_id in self.records:
            return self.records[intent_id]

        record = ExecutionRecord(
            intent_id=intent_id,
            symbol=symbol,
            side=side,
            size=size,
            status="INTENT",
        )

        self.records[intent_id] = record
        return record

    # -----------------------------
    # UPDATE STATUS
    # -----------------------------

    def mark_sent(self, intent_id: str, exchange_order_id: str):
        rec = self.records.get(intent_id)
        if not rec:
            return

        rec.status = "SENT"
        rec.exchange_order_id = exchange_order_id

    def mark_filled(self, intent_id: str):
        rec = self.records.get(intent_id)
        if not rec:
            return

        rec.status = "FILLED"

    def mark_failed(self, intent_id: str):
        rec = self.records.get(intent_id)
        if not rec:
            return

        rec.status = "FAILED"

    # -----------------------------
    # QUERY
    # -----------------------------

    def is_processed(self, intent_id: str) -> bool:
        rec = self.records.get(intent_id)
        return rec is not None and rec.status in ["SENT", "FILLED"]

    def get_active_orders(self):
        return [
            r for r in self.records.values()
            if r.status in ["INTENT", "SENT"]
        ]