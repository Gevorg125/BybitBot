from __future__ import annotations

import logging
import threading
import time
from typing import Optional

from core.journal_queue import JournalQueue


class PositionSupervisor:
    """
    Read-only supervisor для S0.

    Сейчас:
    - читает active positions;
    - читает open orders;
    - пишет system events;
    - НЕ открывает сделки;
    - НЕ закрывает сделки;
    - НЕ меняет TP/SL.

    Позже:
    - будет делать recovery;
    - будет контролировать позиции вне universe;
    - будет отдавать active_position_symbols в MarketStreamEngine.
    """

    def __init__(
        self,
        exchange,
        configured_symbols: list[str],
        journal_queue: Optional[JournalQueue] = None,
        refresh_interval_seconds: int = 30,
    ):
        self.exchange = exchange
        self.configured_symbols = list(dict.fromkeys(configured_symbols))
        self.journal_queue = journal_queue
        self.refresh_interval_seconds = refresh_interval_seconds

        self.active_positions: list[dict] = []
        self.open_orders: list[dict] = []

        self.active_position_symbols: list[str] = []
        self.open_order_symbols: list[str] = []

        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self):
        if self._thread and self._thread.is_alive():
            return

        self._stop_event.clear()

        self._thread = threading.Thread(
            target=self._run,
            name="PositionSupervisor",
            daemon=False,
        )
        self._thread.start()

        logging.info("POSITION SUPERVISOR STARTED")

    def stop(self, timeout: float = 10.0):
        self._stop_event.set()

        if self._thread:
            self._thread.join(timeout=timeout)

            if self._thread.is_alive():
                logging.critical(
                    "POSITION SUPERVISOR DID NOT STOP WITHIN TIMEOUT"
                )

        logging.info("POSITION SUPERVISOR STOPPED")

    def refresh_once(self):
        positions = self._fetch_positions()
        open_orders = self._fetch_open_orders()

        self.active_positions = [
            position for position in positions
            if self._is_active_position(position)
        ]

        self.open_orders = open_orders

        self.active_position_symbols = self._unique_symbols(
            self.active_positions
        )
        self.open_order_symbols = self._unique_symbols(
            self.open_orders
        )

        logging.info(
            "POSITION SUPERVISOR SNAPSHOT | "
            f"active_positions={len(self.active_positions)} | "
            f"active_symbols={self.active_position_symbols} | "
            f"open_orders={len(self.open_orders)} | "
            f"open_order_symbols={self.open_order_symbols}"
        )

        if self.journal_queue:
            self.journal_queue.put_system_event(
                event_type="POSITION_SUPERVISOR_SNAPSHOT",
                severity="INFO",
                message="Position supervisor snapshot refreshed",
                details={
                    "active_positions": len(self.active_positions),
                    "active_position_symbols": self.active_position_symbols,
                    "open_orders": len(self.open_orders),
                    "open_order_symbols": self.open_order_symbols,
                },
            )

    def get_stream_symbols(self) -> list[str]:
        return list(dict.fromkeys(
            self.configured_symbols
            + self.active_position_symbols
            + self.open_order_symbols
        ))

    def _run(self):
        while not self._stop_event.is_set():
            try:
                self.refresh_once()

            except Exception as e:
                logging.exception(
                    f"POSITION SUPERVISOR REFRESH FAILED | error={e}"
                )

                if self.journal_queue:
                    self.journal_queue.put_system_event(
                        event_type="POSITION_SUPERVISOR_ERROR",
                        severity="ERROR",
                        message=str(e),
                        details={},
                    )

            self._responsive_sleep(self.refresh_interval_seconds)

    def _responsive_sleep(self, seconds: float):
        deadline = time.time() + seconds

        while time.time() < deadline:
            if self._stop_event.is_set():
                break

            time.sleep(0.2)

    def _fetch_positions(self) -> list[dict]:
        try:
            positions = self.exchange.fetch_positions()
            return positions or []

        except Exception as e:
            logging.warning(
                f"POSITION SUPERVISOR | bulk fetch_positions failed | error={e}"
            )

        result: list[dict] = []

        for symbol in self.configured_symbols:
            try:
                result.extend(self.exchange.fetch_positions([symbol]) or [])
            except Exception as e:
                logging.warning(
                    f"{symbol} | POSITION SUPERVISOR | "
                    f"fetch_positions failed | error={e}"
                )

        return result

    def _fetch_open_orders(self) -> list[dict]:
        try:
            orders = self.exchange.fetch_open_orders()
            return orders or []

        except Exception as e:
            logging.warning(
                f"POSITION SUPERVISOR | bulk fetch_open_orders failed | error={e}"
            )

        result: list[dict] = []

        symbols = list(dict.fromkeys(
            self.configured_symbols + self.active_position_symbols
        ))

        for symbol in symbols:
            try:
                result.extend(self.exchange.fetch_open_orders(symbol) or [])
            except Exception as e:
                logging.warning(
                    f"{symbol} | POSITION SUPERVISOR | "
                    f"fetch_open_orders failed | error={e}"
                )

        return result

    def _is_active_position(self, position: dict) -> bool:
        contracts = position.get("contracts")

        try:
            contracts_float = float(contracts or 0)
        except Exception:
            contracts_float = 0.0

        return contracts_float != 0

    def _unique_symbols(self, items: list[dict]) -> list[str]:
        symbols: list[str] = []

        for item in items:
            symbol = item.get("symbol")

            if not symbol:
                continue

            if symbol not in symbols:
                symbols.append(symbol)

        return symbols