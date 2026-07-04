import time
import sqlite3
import hashlib
import json
from dataclasses import dataclass
from typing import List, Optional, Dict


# -----------------------------
# LEDGER ENTRY
# -----------------------------

@dataclass
class LedgerEntry:
    id: Optional[int]
    timestamp: float
    type: str
    symbol: Optional[str]
    amount: float
    meta: Dict
    prev_hash: str
    hash: str


# -----------------------------
# CRYPTO LEDGER
# -----------------------------

class CryptographicLedger:
    def __init__(self, db_path: str = "data/ledger.db"):
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self._create_table()

    # -----------------------------
    # INIT TABLE
    # -----------------------------

    def _create_table(self):
        cur = self.conn.cursor()

        cur.execute("""
        CREATE TABLE IF NOT EXISTS ledger (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp REAL,
            type TEXT,
            symbol TEXT,
            amount REAL,
            meta TEXT,
            prev_hash TEXT,
            hash TEXT
        )
        """)

        self.conn.commit()

    # -----------------------------
    # HASHING
    # -----------------------------

    def _compute_hash(self, data: str) -> str:
        return hashlib.sha256(data.encode()).hexdigest()

    def _get_last_hash(self) -> str:
        cur = self.conn.cursor()
        cur.execute("SELECT hash FROM ledger ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
        return row[0] if row else "GENESIS"

    # -----------------------------
    # WRITE ENTRY (CHAINED)
    # -----------------------------

    def add(self, entry_type: str, symbol: str, amount: float, meta: Dict = None):
        prev_hash = self._get_last_hash()

        payload = {
            "timestamp": time.time(),
            "type": entry_type,
            "symbol": symbol,
            "amount": amount,
            "meta": meta or {},
            "prev_hash": prev_hash,
        }

        hash_value = self._compute_hash(json.dumps(payload, sort_keys=True))

        cur = self.conn.cursor()

        cur.execute("""
        INSERT INTO ledger (
            timestamp, type, symbol, amount,
            meta, prev_hash, hash
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            payload["timestamp"],
            entry_type,
            symbol,
            amount,
            json.dumps(meta or {}),
            prev_hash,
            hash_value
        ))

        self.conn.commit()

    # -----------------------------
    # HIGH LEVEL API
    # -----------------------------

    def record_trade(self, symbol: str, pnl: float, meta: Dict = None):
        self.add("TRADE", symbol, pnl, meta)

    def record_fee(self, symbol: str, fee: float, meta: Dict = None):
        self.add("FEE", symbol, -abs(fee), meta)

    def record_funding(self, symbol: str, funding: float, meta: Dict = None):
        self.add("FUNDING", symbol, funding, meta)

    def record_adjustment(self, symbol: str, amount: float, meta: Dict = None):
        self.add("ADJUSTMENT", symbol, amount, meta)

    # -----------------------------
    # AUDIT VERIFICATION
    # -----------------------------

    def verify_integrity(self) -> bool:
        cur = self.conn.cursor()
        cur.execute("SELECT id, timestamp, type, symbol, amount, meta, prev_hash, hash FROM ledger ORDER BY id ASC")

        rows = cur.fetchall()

        prev_hash = "GENESIS"

        for row in rows:
            id_, ts, t, sym, amt, meta, prev, h = row

            payload = {
                "timestamp": ts,
                "type": t,
                "symbol": sym,
                "amount": amt,
                "meta": json.loads(meta) if meta else {},
                "prev_hash": prev,
            }

            computed = self._compute_hash(json.dumps(payload, sort_keys=True))

            # check chain link
            if prev != prev_hash:
                return False

            # check hash integrity
            if computed != h:
                return False

            prev_hash = h

        return True

    # -----------------------------
    # PNL FROM LEDGER
    # -----------------------------

    def get_pnl(self) -> Dict:
        cur = self.conn.cursor()
        cur.execute("SELECT type, amount FROM ledger")

        pnl = {
            "realized": 0.0,
            "fees": 0.0,
            "funding": 0.0,
            "total": 0.0,
        }

        for t, amount in cur.fetchall():
            pnl["total"] += amount

            if t == "TRADE":
                pnl["realized"] += amount
            elif t == "FEE":
                pnl["fees"] += amount
            elif t == "FUNDING":
                pnl["funding"] += amount

        return pnl