from __future__ import annotations

import csv
import logging
import threading
import time
from datetime import datetime
from pathlib import Path

from core.journal_queue import JournalQueue
from core.system_event_journal import SYSTEM_EVENT_FIELDS, SystemEvent


BASE_DIR = Path(__file__).resolve().parent.parent
DAILY_LOG_DIR = BASE_DIR / "logs" / "daily"


class JournalWriter:
    """
    Batch writer для system events.

    S0-версия пишет только system_events_YYYY-MM-DD.csv.
    Позже этот слой расширится на trades/shadow_signals и SQLite WAL.
    """

    def __init__(
        self,
        journal_queue: JournalQueue,
        flush_interval_seconds: float = 2.0,
        batch_size: int = 500,
        directory: Path = DAILY_LOG_DIR,
    ):
        self.journal_queue = journal_queue
        self.flush_interval_seconds = flush_interval_seconds
        self.batch_size = batch_size
        self.directory = directory

        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

        self.directory.mkdir(parents=True, exist_ok=True)

    def start(self):
        if self._thread and self._thread.is_alive():
            return

        self._stop_event.clear()

        self._thread = threading.Thread(
            target=self._run,
            name="JournalWriter",
            daemon=False,
        )
        self._thread.start()

        logging.info("JOURNAL WRITER STARTED")

    def stop(self, timeout: float = 10.0):
        self._stop_event.set()

        if self._thread:
            self._thread.join(timeout=timeout)

            if self._thread.is_alive():
                logging.critical("JOURNAL WRITER DID NOT STOP WITHIN TIMEOUT")

        self._flush_remaining()

        logging.info("JOURNAL WRITER STOPPED")

    def _run(self):
        while not self._stop_event.is_set():
            events = self.journal_queue.get_batch(
                max_items=self.batch_size,
                timeout_seconds=self.flush_interval_seconds,
            )

            if not events:
                continue

            self._write_events(events)
            self.journal_queue.task_done_for_batch(len(events))

    def _flush_remaining(self):
        while self.journal_queue.size() > 0:
            events = self.journal_queue.get_batch(
                max_items=self.batch_size,
                timeout_seconds=0.1,
            )

            if not events:
                break

            self._write_events(events)
            self.journal_queue.task_done_for_batch(len(events))

    def _write_events(self, events: list[SystemEvent]):
        if not events:
            return

        path = self._get_today_path()

        try:
            file_exists = path.exists()

            with open(path, mode="a", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(
                    f,
                    fieldnames=SYSTEM_EVENT_FIELDS,
                )

                if not file_exists:
                    writer.writeheader()

                for event in events:
                    writer.writerow(event.to_csv_row())

        except Exception as e:
            logging.exception(f"JOURNAL WRITE FAILED | error={e}")

    def _get_today_path(self) -> Path:
        today = datetime.now().strftime("%Y-%m-%d")
        return self.directory / f"system_events_{today}.csv"