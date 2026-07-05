import time
import logging
from typing import Optional


class PositionGuard:
    """
    Кэшированный защитный слой.

    Проблема старой версии:
    - fetch_positions/fetch_open_orders вызывались много раз по каждому символу;
    - при росте количества символов это быстро упирается в REST rate limits.

    Новая версия:
    - один раз за цикл делает refresh();
    - хранит кэш позиций и open orders;
    - SystemRunner и RiskEngine используют уже готовый снимок.
    """

    def __init__(
        self,
        exchange,
        cooldown_seconds: int = 60,
        failure_cooldown_seconds: int = 30,
        block_if_any_position_exists: bool = True,
        block_if_open_orders_exist: bool = True,
    ):
        self.exchange = exchange
        self.cooldown_seconds = cooldown_seconds
        self.failure_cooldown_seconds = failure_cooldown_seconds
        self.block_if_any_position_exists = block_if_any_position_exists
        self.block_if_open_orders_exist = block_if_open_orders_exist

        self.last_trade_time: dict[str, float] = {}
        self.last_attempt_time: dict[str, float] = {}
        self.local_positions: dict[str, str] = {}

        self.positions_cache: dict[str, list[dict]] = {}
        self.open_orders_cache: dict[str, list[dict]] = {}

        self.last_refresh_time = 0.0

    def refresh(self, symbols: list[str]):
        self.positions_cache = {symbol: [] for symbol in symbols}
        self.open_orders_cache = {symbol: [] for symbol in symbols}

        self._refresh_positions(symbols)
        self._refresh_open_orders(symbols)

        self.last_refresh_time = time.time()

    def can_enter(self, symbol: str, side: str) -> bool:
        side = side.lower().strip()

        if not self._attempt_cooldown_passed(symbol):
            logging.warning(
                f"{symbol} | ENTRY BLOCKED | attempt cooldown active"
            )
            return False

        if not self._trade_cooldown_passed(symbol):
            logging.warning(
                f"{symbol} | ENTRY BLOCKED | trade cooldown active"
            )
            return False

        if self._has_same_local_position(symbol, side):
            logging.warning(
                f"{symbol} | ENTRY BLOCKED | same local position already registered"
            )
            return False

        if self.block_if_open_orders_exist and self.has_open_orders(symbol):
            logging.warning(
                f"{symbol} | ENTRY BLOCKED | open orders exist on exchange"
            )
            return False

        active_position = self.get_active_position(symbol)

        if active_position:
            position_side = active_position.get("side")
            contracts = active_position.get("contracts")
            entry_price = active_position.get("entryPrice")

            logging.warning(
                f"{symbol} | ENTRY BLOCKED | active exchange position exists | "
                f"side={position_side} | contracts={contracts} | entry={entry_price}"
            )

            if self.block_if_any_position_exists:
                return False

        return True

    def register_attempt(self, symbol: str):
        self.last_attempt_time[symbol] = time.time()

        logging.info(
            f"{symbol} | POSITION GUARD ATTEMPT REGISTERED"
        )

    def register_trade(self, symbol: str, side: str):
        side = side.lower().strip()

        self.last_trade_time[symbol] = time.time()
        self.last_attempt_time[symbol] = time.time()
        self.local_positions[symbol] = side

        logging.info(
            f"{symbol} | POSITION GUARD TRADE REGISTERED | side={side}"
        )

    def get_active_position(self, symbol: str) -> Optional[dict]:
        positions = self.positions_cache.get(symbol, [])

        for position in positions:
            if self._is_active_position(position):
                return position

        return None

    def get_active_positions(self) -> list[dict]:
        result = []

        for positions in self.positions_cache.values():
            for position in positions:
                if self._is_active_position(position):
                    result.append(position)

        return result

    def get_open_orders(self, symbol: str) -> list[dict]:
        return self.open_orders_cache.get(symbol, [])

    def get_all_open_orders(self) -> list[dict]:
        result = []

        for orders in self.open_orders_cache.values():
            result.extend(orders)

        return result

    def has_open_orders(self, symbol: str) -> bool:
        return len(self.open_orders_cache.get(symbol, [])) > 0

    def _refresh_positions(self, symbols: list[str]):
        try:
            positions = self.exchange.fetch_positions()

            for position in positions:
                symbol = position.get("symbol")

                if symbol not in self.positions_cache:
                    continue

                self.positions_cache[symbol].append(position)

            return

        except Exception as e:
            logging.warning(
                f"POSITION BULK REFRESH FAILED | fallback per symbol | error={e}"
            )

        for symbol in symbols:
            try:
                positions = self.exchange.fetch_positions([symbol])
                self.positions_cache[symbol] = positions

            except Exception as e:
                logging.warning(
                    f"{symbol} | POSITION REFRESH FAILED | error={e}"
                )
                self.positions_cache[symbol] = []

    def _refresh_open_orders(self, symbols: list[str]):
        try:
            orders = self.exchange.fetch_open_orders()

            for order in orders:
                symbol = order.get("symbol")

                if symbol not in self.open_orders_cache:
                    continue

                self.open_orders_cache[symbol].append(order)

            return

        except Exception as e:
            logging.warning(
                f"OPEN ORDERS BULK REFRESH FAILED | fallback per symbol | error={e}"
            )

        for symbol in symbols:
            try:
                orders = self.exchange.fetch_open_orders(symbol)
                self.open_orders_cache[symbol] = orders

            except Exception as e:
                logging.warning(
                    f"{symbol} | OPEN ORDERS REFRESH FAILED | error={e}"
                )
                self.open_orders_cache[symbol] = []

    def _is_active_position(self, position: dict) -> bool:
        contracts = position.get("contracts")

        try:
            contracts_float = float(contracts or 0)
        except Exception:
            contracts_float = 0.0

        return contracts_float != 0

    def _attempt_cooldown_passed(self, symbol: str) -> bool:
        last_time = self.last_attempt_time.get(symbol)

        if last_time is None:
            return True

        elapsed = time.time() - last_time

        return elapsed >= self.failure_cooldown_seconds

    def _trade_cooldown_passed(self, symbol: str) -> bool:
        last_time = self.last_trade_time.get(symbol)

        if last_time is None:
            return True

        elapsed = time.time() - last_time

        return elapsed >= self.cooldown_seconds

    def _has_same_local_position(self, symbol: str, side: str) -> bool:
        local_side = self.local_positions.get(symbol)

        if local_side is None:
            return False

        return local_side == side