from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(frozen=True)
class WssWatchdogSnapshot:
    total_symbols: int
    stale_symbols: list[str]
    fresh_symbols: list[str]
    never_seen_symbols: list[str]
    stale_pct: float
    is_global_stale: bool
    ages: dict[str, float | None] = field(default_factory=dict)


class WssWatchdog:
    """
    Следит за свежестью WebSocket данных.

    S0-версия:
    - фиксирует timestamp последнего WSS-сообщения по каждому symbol;
    - умеет сказать, какие symbols stale;
    - не управляет reconnect напрямую.
    """

    def __init__(
        self,
        symbols: list[str],
        max_stale_seconds: float = 5.0,
        global_stale_symbol_pct: float = 0.20,
    ):
        self.symbols = list(dict.fromkeys(symbols))
        self.max_stale_seconds = float(max_stale_seconds)
        self.global_stale_symbol_pct = float(global_stale_symbol_pct)

        self._last_update_time: dict[str, float | None] = {
            symbol: None for symbol in self.symbols
        }
        self._last_topic: dict[str, str] = {
            symbol: "" for symbol in self.symbols
        }
        self._last_exchange_timestamp: dict[str, int | None] = {
            symbol: None for symbol in self.symbols
        }

    def ensure_symbol(self, symbol: str):
        if symbol in self._last_update_time:
            return

        self.symbols.append(symbol)
        self._last_update_time[symbol] = None
        self._last_topic[symbol] = ""
        self._last_exchange_timestamp[symbol] = None

    def mark_update(
        self,
        symbol: str,
        topic: str,
        exchange_timestamp: int | None = None,
    ):
        self.ensure_symbol(symbol)

        self._last_update_time[symbol] = time.time()
        self._last_topic[symbol] = topic
        self._last_exchange_timestamp[symbol] = exchange_timestamp

    def age_seconds(self, symbol: str) -> float | None:
        last_update = self._last_update_time.get(symbol)

        if last_update is None:
            return None

        return time.time() - last_update

    def is_symbol_stale(self, symbol: str) -> bool:
        age = self.age_seconds(symbol)

        if age is None:
            return True

        return age > self.max_stale_seconds

    def snapshot(self) -> WssWatchdogSnapshot:
        stale_symbols: list[str] = []
        fresh_symbols: list[str] = []
        never_seen_symbols: list[str] = []
        ages: dict[str, float | None] = {}

        for symbol in self.symbols:
            age = self.age_seconds(symbol)
            ages[symbol] = age

            if age is None:
                never_seen_symbols.append(symbol)
                stale_symbols.append(symbol)
                continue

            if age > self.max_stale_seconds:
                stale_symbols.append(symbol)
            else:
                fresh_symbols.append(symbol)

        total = len(self.symbols)
        stale_pct = len(stale_symbols) / total if total else 0.0

        return WssWatchdogSnapshot(
            total_symbols=total,
            stale_symbols=stale_symbols,
            fresh_symbols=fresh_symbols,
            never_seen_symbols=never_seen_symbols,
            stale_pct=stale_pct,
            is_global_stale=stale_pct > self.global_stale_symbol_pct,
            ages=ages,
        )