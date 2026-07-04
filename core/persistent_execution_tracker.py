import time
import sqlite3
from dataclasses import dataclass
from typing import Optional, List


@dataclass
class ExecutionRecord:
    intent_id: str
    symbol: str
    side: str
    size: float

    status: str
    exchange_order_id: Optional[str]

    created_at: float
    updated_at: float


class PersistentExecutionTracker:
    def __init__(self, db_path: str = "data/execution.db"):
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self._create_table()

    # -----------------------------
    # INIT DB
    # -----------------------------

    def _create_table(self):
        cursor = self.conn.cursor()

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS execution_records (
            intent_id TEXT PRIMARY KEY,
            symbol TEXT,
            side TEXT,
            size REAL,
            status TEXT,
            exchange_order_id TEXT,
            created_at REAL,
            updated_at REAL
        )
        """)

        self.conn.commit()

    # -----------------------------
    # REGISTER INTENT
    # -----------------------------

    def register_intent(self, intent_id: str, symbol: str, side: str, size: float):
        if self.get(intent_id):
            return

        now = time.time()

        cursor = self.conn.cursor()
        cursor.execute("""
            INSERT INTO execution_records (
                intent_id, symbol, side, size,
                status, exchange_order_id,
                created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            intent_id,
            symbol,
            side,
            size,
            "INTENT",
            None,
            now,
            now
        ))

        self.conn.commit()

    # -----------------------------
    # STATE UPDATES
    # -----------------------------

    def mark_sent(self, intent_id: str, order_id: str):
        self._update(intent_id, "SENT", order_id)

    def mark_filled(self, intent_id: str):
        self._update(intent_id, "FILLED", None)

    def mark_failed(self, intent_id: str):
        self._update(intent_id, "FAILED", None)

    def _update(self, intent_id: str, status: str, order_id: Optional[str]):
        cursor = self.conn.cursor()

        cursor.execute("""
            UPDATE execution_records
            SET status = ?,
                exchange_order_id = COALESCE(?, exchange_order_id),
                updated_at = ?
            WHERE intent_id = ?
        """, (
            status,
            order_id,
            time.time(),
            intent_id
        ))

        self.conn.commit()

    # -----------------------------
    # QUERY METHODS
    # -----------------------------

    def is_processed(self, intent_id: str) -> bool:
        rec = self.get(intent_id)
        if not rec:
            return False
        return rec.status in ["SENT", "FILLED"]

    def get(self, intent_id: str) -> Optional[ExecutionRecord]:
        cursor = self.conn.cursor()

        cursor.execute("""
            SELECT * FROM execution_records
            WHERE intent_id = ?
        """, (intent_id,))

        row = cursor.fetchone()

        if not row:
            return None

        return ExecutionRecord(
            intent_id=row[0],
            symbol=row[1],
            side=row[2],
            size=row[3],
            status=row[4],
            exchange_order_id=row[5],
            created_at=row[6],
            updated_at=row[7],
        )

    def get_active(self) -> List[ExecutionRecord]:
        cursor = self.conn.cursor()

        cursor.execute("""
            SELECT * FROM execution_records
            WHERE status IN ('INTENT', 'SENT')
        """)

        rows = cursor.fetchall()

        return [
            ExecutionRecord(
                intent_id=r[0],
                symbol=r[1],
                side=r[2],
                size=r[3],
                status=r[4],
                exchange_order_id=r[5],
                created_at=r[6],
                updated_at=r[7],
            )
            for r in rows
        ]