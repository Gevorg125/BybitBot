from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


SYSTEM_EVENT_FIELDS = [
    "timestamp",
    "event_type",
    "severity",
    "symbol",
    "message",
    "details",
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class SystemEvent:
    timestamp: str
    event_type: str
    severity: str
    symbol: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        event_type: str,
        severity: str = "INFO",
        symbol: str = "",
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> "SystemEvent":
        return cls(
            timestamp=utc_now_iso(),
            event_type=str(event_type),
            severity=str(severity).upper(),
            symbol=str(symbol or ""),
            message=str(message or ""),
            details=details or {},
        )

    def to_csv_row(self) -> dict[str, str]:
        return {
            "timestamp": self.timestamp,
            "event_type": self.event_type,
            "severity": self.severity,
            "symbol": self.symbol,
            "message": self.message,
            "details": json.dumps(
                self.details,
                ensure_ascii=False,
                separators=(",", ":"),
                default=str,
            ),
        }