from __future__ import annotations

import logging
import queue
from typing import Optional

from core.system_event_journal import SystemEvent


class JournalQueue:
    """
    Очередь событий для real-time журналов.

    Важно:
    торговый поток не должен напрямую писать в SQLite/CSV.
    Он кладет событие в очередь, а отдельный writer пишет batch на диск.
    """

    def __init__(self, max_size: int = 10000):
        self._queue: queue.Queue[SystemEvent] = queue.Queue(maxsize=max_size)
        self.max_size = max_size

    def put(
        self,
        event: SystemEvent,
        timeout_ms: int = 50,
    ) -> bool:
        try:
            self._queue.put(
                event,
                block=True,
                timeout=max(0.001, timeout_ms / 1000),
            )
            return True

        except queue.Full:
            logging.critical(
                "JOURNAL QUEUE OVERFLOW | "
                f"event_type={event.event_type} | "
                f"symbol={event.symbol} | "
                f"max_size={self.max_size}"
            )
            return False

    def put_system_event(
        self,
        event_type: str,
        severity: str = "INFO",
        symbol: str = "",
        message: str = "",
        details: Optional[dict] = None,
        timeout_ms: int = 50,
    ) -> bool:
        event = SystemEvent.create(
            event_type=event_type,
            severity=severity,
            symbol=symbol,
            message=message,
            details=details or {},
        )

        return self.put(event, timeout_ms=timeout_ms)

    def get_batch(
        self,
        max_items: int = 500,
        timeout_seconds: float = 1.0,
    ) -> list[SystemEvent]:
        events: list[SystemEvent] = []

        try:
            first_event = self._queue.get(
                block=True,
                timeout=max(0.001, timeout_seconds),
            )
            events.append(first_event)

        except queue.Empty:
            return events

        while len(events) < max_items:
            try:
                events.append(self._queue.get_nowait())
            except queue.Empty:
                break

        return events

    def task_done_for_batch(self, count: int):
        for _ in range(count):
            try:
                self._queue.task_done()
            except ValueError:
                break

    def size(self) -> int:
        return self._queue.qsize()