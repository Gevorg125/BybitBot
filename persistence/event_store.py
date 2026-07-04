import json
import uuid
import time
from dataclasses import dataclass
from typing import Optional

from persistence.sqlite_db import SQLiteDB


# -----------------------------
# EVENT MODEL
# -----------------------------

@dataclass(frozen=True)
class Event:
    event_id: str
    event_type: str
    timestamp: int
    payload: dict
    correlation_id: Optional[str] = None


def create_event(event_type: str, payload: dict, correlation_id: str | None = None) -> Event:
    return Event(
        event_id=str(uuid.uuid4()),
        event_type=event_type,
        timestamp=int(time.time() * 1000),
        payload=payload,
        correlation_id=correlation_id,
    )


# -----------------------------
# EVENT STORE (clean layer)
# -----------------------------

class EventStore:
    def __init__(self, db: SQLiteDB):
        self.db = db

    # -------------------------
    # WRITE (append-only)
    # -------------------------

    def append(self, event: Event):
        self.db.execute(
            """
            INSERT INTO events (id, event_type, timestamp, payload, correlation_id)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                event.event_id,
                event.event_type,
                event.timestamp,
                json.dumps(event.payload),
                event.correlation_id,
            ),
        )

    # -------------------------
    # READ
    # -------------------------

    def get_all(self) -> list[Event]:
        rows = self.db.fetchall(
            """
            SELECT id, event_type, timestamp, payload, correlation_id
            FROM events
            ORDER BY timestamp
            """
        )

        return [
            Event(
                event_id=row["id"],
                event_type=row["event_type"],
                timestamp=row["timestamp"],
                payload=json.loads(row["payload"]),
                correlation_id=row["correlation_id"],
            )
            for row in rows
        ]

    def get_by_type(self, event_type: str) -> list[Event]:
        rows = self.db.fetchall(
            """
            SELECT id, event_type, timestamp, payload, correlation_id
            FROM events
            WHERE event_type = ?
            ORDER BY timestamp
            """,
            (event_type,),
        )

        return [
            Event(
                event_id=row["id"],
                event_type=row["event_type"],
                timestamp=row["timestamp"],
                payload=json.loads(row["payload"]),
                correlation_id=row["correlation_id"],
            )
            for row in rows
        ]