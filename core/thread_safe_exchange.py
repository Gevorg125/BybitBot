import threading
import functools
import logging
from typing import Any, Optional


class ThreadSafeExchangeProxy:
    """
    Потокобезопасная оболочка над ccxt exchange.

    Проблема:
    ccxt exchange object не гарантирует thread-safety.
    Если основной поток и AuditThread одновременно вызывают fetch/create/cancel,
    можно получить race condition внутри HTTP-сессии или rate limiter.

    Решение:
    Все callable-методы exchange проходят через общий RLock.
    Один и тот же proxy передается во все движки:
    - SystemRunner
    - ExecutionEngine
    - MarketDataEngine
    - MicrostructureEngine
    - PositionGuard
    - ExchangeSetup
    """

    def __init__(self, exchange: Any, lock: Optional[Any] = None):
        self._exchange = exchange
        self._lock = lock or threading.RLock()

    @property
    def lock(self):
        return self._lock

    @property
    def raw_exchange(self):
        return self._exchange

    def __getattr__(self, name: str):
        attr = getattr(self._exchange, name)

        if not callable(attr):
            return attr

        @functools.wraps(attr)
        def locked_call(*args, **kwargs):
            with self._lock:
                return attr(*args, **kwargs)

        return locked_call

    def describe_lock_state(self) -> str:
        return f"ThreadSafeExchangeProxy(lock_id={id(self._lock)})"


class ThreadHealth:
    """
    Общий health-state для фоновых потоков.

    Если AuditThread ловит критическую ошибку, он выставляет fatal flag.
    Main/SystemRunner сможет увидеть это и остановить торговлю.
    """

    def __init__(self):
        self._lock = threading.RLock()
        self._fatal_error: Optional[str] = None

    def report_fatal(self, source: str, error: Exception | str):
        with self._lock:
            self._fatal_error = f"{source}: {error}"
            logging.critical(f"THREAD FATAL ERROR | {self._fatal_error}")

    def has_fatal_error(self) -> bool:
        with self._lock:
            return self._fatal_error is not None

    def get_fatal_error(self) -> Optional[str]:
        with self._lock:
            return self._fatal_error