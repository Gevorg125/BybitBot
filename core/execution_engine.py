import time
import hashlib
import logging
from dataclasses import dataclass
from typing import Any, Optional

from config.settings import settings


@dataclass
class ExecutionResult:
    success: bool
    symbol: str
    side: str
    size: float
    order_id: Optional[str] = None
    client_order_id: Optional[str] = None
    status: Optional[str] = None
    filled: Optional[float] = None
    average_price: Optional[float] = None
    reference_price: Optional[float] = None
    atr: Optional[float] = None
    stop_loss_price: Optional[float] = None
    take_profit_price: Optional[float] = None
    reason: Optional[str] = None
    raw_order: Optional[dict[str, Any]] = None
    verified_order: Optional[dict[str, Any]] = None
    positions: Optional[list[dict[str, Any]]] = None


class ExecutionEngine:
    """
    Safe execution layer for Bybit USDT perpetual futures.

    Ключевая логика:
    - основной вход делается отдельным protected IOC limit order;
    - SL/TP НЕ полагаются на абстрактные params внутри entry order;
    - после появления позиции бот отдельно вызывает Bybit trading-stop;
    - защита проверяется через реальные reduceOnly open orders;
    - если позиция есть, но TP/SL не подтверждены — emergency close;
    - если позиции нет, но остались reduceOnly TP/SL — бот их отменяет;
    - используется deterministic orderLinkId для защиты от double submit.
    """

    def __init__(
        self,
        exchange,
        verify_delay_seconds: float | None = None,
        verify_retries: int | None = None,
        atr_timeframe: str | None = None,
        atr_period: int | None = None,
        atr_sl_multiplier: float | None = None,
        atr_tp_multiplier: float | None = None,
        risk_per_trade_pct: float | None = None,
        max_position_notional_pct: float | None = None,
        max_slippage_pct: float | None = None,
    ):
        self.exchange = exchange

        self.verify_delay_seconds = (
            verify_delay_seconds
            if verify_delay_seconds is not None
            else settings.execution_verify_delay_seconds
        )

        self.verify_retries = (
            verify_retries
            if verify_retries is not None
            else settings.execution_verify_retries
        )

        self.atr_timeframe = atr_timeframe or settings.atr_timeframe
        self.atr_period = atr_period or settings.atr_period

        self.atr_sl_multiplier = (
            atr_sl_multiplier
            if atr_sl_multiplier is not None
            else settings.atr_sl_multiplier
        )

        self.atr_tp_multiplier = (
            atr_tp_multiplier
            if atr_tp_multiplier is not None
            else settings.atr_tp_multiplier
        )

        self.risk_per_trade_pct = (
            risk_per_trade_pct
            if risk_per_trade_pct is not None
            else settings.risk_per_trade_pct
        )

        self.max_position_notional_pct = (
            max_position_notional_pct
            if max_position_notional_pct is not None
            else settings.max_position_notional_pct
        )

        self.max_slippage_pct = (
            max_slippage_pct
            if max_slippage_pct is not None
            else settings.max_slippage_pct
        )

    # ======================================================
    # PUBLIC EXECUTION
    # ======================================================

    def execute(self, intent: dict) -> ExecutionResult:
        symbol = intent["symbol"]
        side = intent["side"].lower().strip()
        equity = float(intent["equity"])

        order_link_id = self._build_order_link_id(symbol=symbol, side=side)

        try:
            existing_position = self._get_active_position(symbol)

            if existing_position:
                logging.warning(
                    f"{symbol} | EXECUTION BLOCKED | active position already exists"
                )

                return ExecutionResult(
                    success=False,
                    symbol=symbol,
                    side=side,
                    size=0.0,
                    reason="ACTIVE_POSITION_ALREADY_EXISTS",
                    positions=[existing_position],
                )

            reference_price = self._get_reference_price(symbol)
            atr = self._calculate_atr(symbol)

            stop_loss_price, take_profit_price = self._calculate_atr_tpsl_prices(
                symbol=symbol,
                side=side,
                reference_price=reference_price,
                atr=atr,
            )

            size = self._calculate_position_size(
                symbol=symbol,
                equity=equity,
                reference_price=reference_price,
                stop_loss_price=stop_loss_price,
            )

            limit_price = self._calculate_protected_limit_price(
                symbol=symbol,
                side=side,
            )

            logging.info(
                f"EXECUTION REQUEST | symbol={symbol} | side={side} | "
                f"equity={equity} | size={size} | ref={reference_price} | "
                f"atr={atr} | limit={limit_price} | "
                f"SL={stop_loss_price} | TP={take_profit_price} | "
                f"orderLinkId={order_link_id}"
            )

            order = self._send_entry_order(
                symbol=symbol,
                side=side,
                size=size,
                limit_price=limit_price,
                order_link_id=order_link_id,
            )

            order_id = order.get("id")
            client_order_id = order.get("clientOrderId") or order_link_id

            logging.info(
                f"ENTRY ORDER ACCEPTED | symbol={symbol} | "
                f"order_id={order_id} | orderLinkId={client_order_id}"
            )

            active_positions = self._wait_for_active_position(symbol)

            if not active_positions:
                recovered_position = self._recover_position_after_uncertain_order(
                    symbol=symbol,
                    order_link_id=order_link_id,
                )

                if recovered_position:
                    active_positions = [recovered_position]

            if not active_positions:
                logging.warning(
                    f"{symbol} | NO ACTIVE POSITION AFTER ENTRY | "
                    f"entry may be unfilled/rejected"
                )

                return ExecutionResult(
                    success=False,
                    symbol=symbol,
                    side=side,
                    size=size,
                    order_id=order_id,
                    client_order_id=client_order_id,
                    reference_price=reference_price,
                    atr=atr,
                    stop_loss_price=stop_loss_price,
                    take_profit_price=take_profit_price,
                    reason="NO_ACTIVE_POSITION_AFTER_ENTRY",
                    raw_order=order,
                    positions=[],
                )

            self._set_position_protection(
                symbol=symbol,
                stop_loss_price=stop_loss_price,
                take_profit_price=take_profit_price,
            )

            protection_ok = self._audit_symbol_protection(symbol)

            if not protection_ok:
                logging.critical(
                    f"{symbol} | PROTECTION NOT CONFIRMED AFTER ENTRY | "
                    f"emergency close started"
                )

                self.emergency_close_position(symbol)

                return ExecutionResult(
                    success=False,
                    symbol=symbol,
                    side=side,
                    size=size,
                    order_id=order_id,
                    client_order_id=client_order_id,
                    reference_price=reference_price,
                    atr=atr,
                    stop_loss_price=stop_loss_price,
                    take_profit_price=take_profit_price,
                    reason="POSITION_OPENED_WITHOUT_CONFIRMED_PROTECTION",
                    raw_order=order,
                    positions=active_positions,
                )

            for position in active_positions:
                logging.info(
                    f"ACTIVE POSITION PROTECTED | symbol={position.get('symbol')} | "
                    f"side={position.get('side')} | "
                    f"contracts={position.get('contracts')} | "
                    f"entry={position.get('entryPrice')} | "
                    f"mark={position.get('markPrice')} | "
                    f"SL={stop_loss_price} | TP={take_profit_price}"
                )

            return ExecutionResult(
                success=True,
                symbol=symbol,
                side=side,
                size=size,
                order_id=order_id,
                client_order_id=client_order_id,
                reference_price=reference_price,
                atr=atr,
                stop_loss_price=stop_loss_price,
                take_profit_price=take_profit_price,
                reason="ENTRY_FILLED_AND_PROTECTION_CONFIRMED",
                raw_order=order,
                positions=active_positions,
            )

        except KeyboardInterrupt:
            raise

        except Exception as e:
            logging.error(
                f"EXECUTION ERROR | symbol={symbol} | side={side} | "
                f"orderLinkId={order_link_id} | error={e}"
            )

            recovered_position = self._recover_position_after_uncertain_order(
                symbol=symbol,
                order_link_id=order_link_id,
            )

            if recovered_position:
                logging.critical(
                    f"{symbol} | POSITION RECOVERED AFTER EXECUTION ERROR | "
                    f"checking protection"
                )

                protection_ok = self._audit_symbol_protection(symbol)

                if not protection_ok:
                    logging.critical(
                        f"{symbol} | RECOVERED POSITION HAS NO PROTECTION | "
                        f"emergency close started"
                    )
                    self.emergency_close_position(symbol)

                return ExecutionResult(
                    success=False,
                    symbol=symbol,
                    side=side,
                    size=float(recovered_position.get("contracts") or 0),
                    client_order_id=order_link_id,
                    reason="EXECUTION_ERROR_BUT_POSITION_RECOVERED",
                    positions=[recovered_position],
                )

            return ExecutionResult(
                success=False,
                symbol=symbol,
                side=side,
                size=0.0,
                client_order_id=order_link_id,
                reason=str(e),
            )

    # ======================================================
    # PUBLIC SAFETY LOOPS
    # ======================================================

    def audit_protection_loop(self, symbols: list[str]):
        """
        Фоновый аудит защиты.

        Для каждого символа:
        - если позиции нет, но есть reduceOnly TP/SL — отменяем сиротские ордера;
        - если позиция есть, проверяем TP и SL через open orders;
        - если защиты нет — emergency close.
        """

        for symbol in symbols:
            try:
                active_positions = self._fetch_positions_safe(symbol)

                if not active_positions:
                    self.cleanup_orphan_reduce_only_orders(symbol)
                    continue

                protection_ok = self._audit_symbol_protection(symbol)

                if protection_ok:
                    logging.info(f"{symbol} | PROTECTION AUDIT OK")
                    continue

                logging.critical(
                    f"{symbol} | PROTECTION AUDIT FAILED | "
                    f"active position without confirmed TP/SL"
                )

                self.emergency_close_position(symbol)

            except KeyboardInterrupt:
                raise

            except Exception as e:
                logging.error(
                    f"{symbol} | PROTECTION AUDIT ERROR | error={e}"
                )

    def cleanup_orphan_reduce_only_orders(self, symbol: str):
        """
        Если позиции нет, но остались reduceOnly TP/SL-ордера,
        они больше не нужны и могут быть опасны.
        """

        active_positions = self._fetch_positions_safe(symbol)

        if active_positions:
            return

        open_orders = self._fetch_open_orders_safe(symbol)

        for order in open_orders:
            if not self._is_reduce_only_order(order):
                continue

            if not self._is_protection_order(order):
                continue

            order_id = order.get("id")

            if not order_id:
                continue

            try:
                logging.warning(
                    f"{symbol} | CANCEL ORPHAN PROTECTION ORDER | "
                    f"order_id={order_id}"
                )

                self.exchange.cancel_order(
                    id=order_id,
                    symbol=symbol,
                )

            except Exception as e:
                logging.warning(
                    f"{symbol} | CANCEL ORPHAN ORDER FAILED | "
                    f"order_id={order_id} | error={e}"
                )

    def emergency_flatten(self, symbols: list[str]):
        """
        Аварийное закрытие всех позиций по списку символов.

        Используется:
        - kill-switch;
        - серия критических ошибок;
        - отсутствие подтвержденной защиты.
        """

        logging.critical("EMERGENCY FLATTEN STARTED")

        for symbol in symbols:
            try:
                self.emergency_close_position(symbol)
                self.cleanup_orphan_reduce_only_orders(symbol)

            except KeyboardInterrupt:
                raise

            except Exception as e:
                logging.critical(
                    f"{symbol} | EMERGENCY FLATTEN ERROR | error={e}"
                )

        logging.critical("EMERGENCY FLATTEN FINISHED")

    def emergency_close_position(self, symbol: str):
        active_positions = self._fetch_positions_safe(symbol)

        if not active_positions:
            logging.info(f"{symbol} | EMERGENCY CLOSE SKIPPED | no active position")
            self.cleanup_orphan_reduce_only_orders(symbol)
            return

        for position in active_positions:
            contracts = self._to_float(position.get("contracts"))

            if contracts <= 0:
                continue

            position_side = str(position.get("side") or "").lower()

            if position_side == "long":
                close_side = "sell"
            elif position_side == "short":
                close_side = "buy"
            else:
                logging.error(
                    f"{symbol} | UNKNOWN POSITION SIDE | side={position_side}"
                )
                continue

            close_size = float(
                self.exchange.amount_to_precision(symbol, contracts)
            )

            logging.critical(
                f"{symbol} | EMERGENCY CLOSE ORDER | "
                f"side={close_side} | size={close_size}"
            )

            self.exchange.create_order(
                symbol=symbol,
                type="market",
                side=close_side,
                amount=close_size,
                price=None,
                params={
                    "reduceOnly": True,
                    "positionIdx": 0,
                },
            )

        time.sleep(self.verify_delay_seconds)
        self.cleanup_orphan_reduce_only_orders(symbol)

    # ======================================================
    # ENTRY ORDER
    # ======================================================

    def _send_entry_order(
        self,
        symbol: str,
        side: str,
        size: float,
        limit_price: float,
        order_link_id: str,
    ) -> dict[str, Any]:
        return self.exchange.create_order(
            symbol=symbol,
            type="limit",
            side=side,
            amount=size,
            price=limit_price,
            params={
                "timeInForce": "IOC",
                "positionIdx": 0,
                "reduceOnly": False,
                "orderLinkId": order_link_id,
            },
        )

    def _build_order_link_id(self, symbol: str, side: str) -> str:
        """
        Детерминированный idempotency key.

        Один и тот же symbol+side внутри короткого временного окна получает
        одинаковый orderLinkId. Если запрос ушёл на Bybit, но ответ потерялся,
        повторный submit с тем же orderLinkId не должен удвоить экспозицию.
        """

        compact_symbol = (
            symbol.replace("/", "")
            .replace(":", "")
            .replace("-", "")
            .lower()
        )

        bucket = int(time.time() // 30)

        raw = f"bqts|{compact_symbol}|{side}|{bucket}"

        digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:12]

        return f"bqts-{compact_symbol[:10]}-{side[:1]}-{digest}"

    def _recover_position_after_uncertain_order(
        self,
        symbol: str,
        order_link_id: str,
    ) -> Optional[dict]:
        """
        Защита от сетевого timeout.

        Если create_order упал по timeout/connection error, но Bybit всё же
        исполнил ордер, мы должны обнаружить позицию и не отправлять второй ордер.
        """

        try:
            time.sleep(self.verify_delay_seconds)

            active_positions = self._fetch_positions_safe(symbol)

            if active_positions:
                logging.critical(
                    f"{symbol} | ACTIVE POSITION FOUND DURING RECOVERY | "
                    f"orderLinkId={order_link_id}"
                )
                return active_positions[0]

            return None

        except Exception as e:
            logging.error(
                f"{symbol} | RECOVERY CHECK FAILED | "
                f"orderLinkId={order_link_id} | error={e}"
            )
            return None

    # ======================================================
    # POSITION PROTECTION
    # ======================================================

    def _set_position_protection(
        self,
        symbol: str,
        stop_loss_price: float,
        take_profit_price: float,
    ):
        """
        Жесткая установка SL/TP после открытия позиции.

        Используем Bybit V5 position trading-stop через CCXT implicit method.
        Это лучше, чем надеяться, что TP/SL внутри entry params всегда
        атомарно применятся вместе с входом.
        """

        market = self.exchange.market(symbol)
        market_id = market.get("id") or symbol.replace("/", "").replace(":USDT", "")

        params = {
            "category": "linear",
            "symbol": market_id,
            "positionIdx": 0,
            "tpslMode": "Full",
            "stopLoss": str(stop_loss_price),
            "takeProfit": str(take_profit_price),
            "slTriggerBy": "MarkPrice",
            "tpTriggerBy": "MarkPrice",
        }

        logging.info(
            f"{symbol} | SET POSITION PROTECTION | "
            f"SL={stop_loss_price} | TP={take_profit_price}"
        )

        method = self._resolve_trading_stop_method()

        response = method(params)

        logging.info(
            f"{symbol} | SET POSITION PROTECTION RESPONSE | {response}"
        )

        time.sleep(self.verify_delay_seconds)

    def _resolve_trading_stop_method(self):
        snake_name = "private_post_v5_position_trading_stop"
        camel_name = "privatePostV5PositionTradingStop"

        if hasattr(self.exchange, snake_name):
            return getattr(self.exchange, snake_name)

        if hasattr(self.exchange, camel_name):
            return getattr(self.exchange, camel_name)

        raise RuntimeError(
            "CCXT Bybit client does not expose V5 position trading-stop method"
        )

    def _audit_symbol_protection(self, symbol: str) -> bool:
        """
        Проверяем защиту через open orders.

        Защита считается валидной только если:
        - есть активная позиция;
        - есть reduceOnly TakeProfit;
        - есть reduceOnly StopLoss;
        - qty защитных ордеров покрывает размер позиции;
        - side защитных ордеров противоположен позиции;
        - triggerBy = MarkPrice.
        """

        for attempt in range(1, self.verify_retries + 1):
            active_positions = self._fetch_positions_safe(symbol)

            if not active_positions:
                return True

            open_orders = self._fetch_open_orders_safe(symbol)

            for position in active_positions:
                if self._position_has_confirmed_open_order_protection(
                    symbol=symbol,
                    position=position,
                    open_orders=open_orders,
                ):
                    return True

            logging.warning(
                f"{symbol} | PROTECTION VERIFY RETRY "
                f"{attempt}/{self.verify_retries} FAILED"
            )

            time.sleep(self.verify_delay_seconds)

        return False

    def _position_has_confirmed_open_order_protection(
        self,
        symbol: str,
        position: dict,
        open_orders: list[dict],
    ) -> bool:
        contracts = self._to_float(position.get("contracts"))
        position_side = str(position.get("side") or "").lower()

        if contracts <= 0:
            return True

        if position_side == "long":
            required_order_side = "sell"
        elif position_side == "short":
            required_order_side = "buy"
        else:
            logging.warning(
                f"{symbol} | UNKNOWN POSITION SIDE FOR PROTECTION AUDIT | "
                f"side={position_side}"
            )
            return False

        has_tp = False
        has_sl = False

        for order in open_orders:
            if not self._is_reduce_only_order(order):
                continue

            order_side = str(order.get("side") or "").lower()

            if order_side != required_order_side:
                continue

            amount = self._to_float(
                order.get("amount")
                or order.get("remaining")
                or (order.get("info") or {}).get("qty")
            )

            if amount + 1e-12 < contracts:
                continue

            if not self._has_mark_price_trigger(order):
                continue

            if self._is_take_profit_order(order):
                has_tp = True

            if self._is_stop_loss_order(order):
                has_sl = True

        if not has_tp or not has_sl:
            logging.warning(
                f"{symbol} | PROTECTION INCOMPLETE | "
                f"has_tp={has_tp} | has_sl={has_sl} | contracts={contracts}"
            )

        return has_tp and has_sl

    def _has_mark_price_trigger(self, order: dict) -> bool:
        info = order.get("info") or {}

        trigger_by = (
            order.get("triggerBy")
            or info.get("triggerBy")
            or info.get("tpTriggerBy")
            or info.get("slTriggerBy")
        )

        if trigger_by is None:
            return False

        return str(trigger_by).lower() == "markprice"

    def _is_protection_order(self, order: dict) -> bool:
        return self._is_take_profit_order(order) or self._is_stop_loss_order(order)

    def _is_take_profit_order(self, order: dict) -> bool:
        info = order.get("info") or {}

        stop_order_type = str(info.get("stopOrderType") or "").lower()
        create_type = str(info.get("createType") or "").lower()

        return (
            "takeprofit" in stop_order_type
            or "takeprofit" in create_type
            or order.get("takeProfitPrice") is not None
        )

    def _is_stop_loss_order(self, order: dict) -> bool:
        info = order.get("info") or {}

        stop_order_type = str(info.get("stopOrderType") or "").lower()
        create_type = str(info.get("createType") or "").lower()

        return (
            "stoploss" in stop_order_type
            or "stoploss" in create_type
            or order.get("stopLossPrice") is not None
        )

    def _is_reduce_only_order(self, order: dict) -> bool:
        info = order.get("info") or {}

        reduce_only = order.get("reduceOnly")

        if reduce_only is None:
            reduce_only = info.get("reduceOnly")

        if isinstance(reduce_only, bool):
            return reduce_only

        return str(reduce_only).lower() == "true"

    # ======================================================
    # POSITION / ORDER FETCH
    # ======================================================

    def _wait_for_active_position(self, symbol: str) -> list[dict[str, Any]]:
        for attempt in range(1, self.verify_retries + 1):
            time.sleep(self.verify_delay_seconds)

            active_positions = self._fetch_positions_safe(symbol)

            if active_positions:
                return active_positions

            logging.warning(
                f"{symbol} | WAIT POSITION RETRY "
                f"{attempt}/{self.verify_retries} | no active position yet"
            )

        return []

    def _get_active_position(self, symbol: str) -> Optional[dict]:
        positions = self._fetch_positions_safe(symbol)

        if not positions:
            return None

        return positions[0]

    def _fetch_positions_safe(self, symbol: str) -> list[dict[str, Any]]:
        try:
            positions = self.exchange.fetch_positions([symbol])

            active_positions = []

            for position in positions:
                contracts = self._to_float(position.get("contracts"))

                if contracts != 0:
                    active_positions.append(position)

            return active_positions

        except KeyboardInterrupt:
            raise

        except Exception as e:
            logging.warning(
                f"POSITION FETCH FAILED | symbol={symbol} | error={e}"
            )
            return []

    def _fetch_open_orders_safe(self, symbol: str) -> list[dict[str, Any]]:
        try:
            return self.exchange.fetch_open_orders(symbol)

        except KeyboardInterrupt:
            raise

        except Exception as e:
            logging.warning(
                f"OPEN ORDERS FETCH FAILED | symbol={symbol} | error={e}"
            )
            return []

    # ======================================================
    # PRICING / ATR / SIZING
    # ======================================================

    def _get_reference_price(self, symbol: str) -> float:
        ticker = self.exchange.fetch_ticker(symbol)

        price = (
            ticker.get("mark")
            or ticker.get("last")
            or ticker.get("bid")
            or ticker.get("ask")
        )

        if price is None:
            raise ValueError(f"No reference price for symbol={symbol}")

        return float(price)

    def _calculate_atr(self, symbol: str) -> float:
        candles = self.exchange.fetch_ohlcv(
            symbol=symbol,
            timeframe=self.atr_timeframe,
            limit=self.atr_period + 2,
        )

        if len(candles) < self.atr_period + 1:
            raise ValueError(f"Not enough candles for ATR: {symbol}")

        true_ranges = []

        for i in range(1, len(candles)):
            previous_close = float(candles[i - 1][4])
            high = float(candles[i][2])
            low = float(candles[i][3])

            true_range = max(
                high - low,
                abs(high - previous_close),
                abs(low - previous_close),
            )

            true_ranges.append(true_range)

        atr_values = true_ranges[-self.atr_period:]

        atr = sum(atr_values) / len(atr_values)

        if atr <= 0:
            raise ValueError(f"Invalid ATR for symbol={symbol}")

        return float(atr)

    def _calculate_atr_tpsl_prices(
        self,
        symbol: str,
        side: str,
        reference_price: float,
        atr: float,
    ) -> tuple[float, float]:
        stop_distance = atr * self.atr_sl_multiplier
        take_profit_distance = atr * self.atr_tp_multiplier

        if side == "buy":
            stop_loss_price = reference_price - stop_distance
            take_profit_price = reference_price + take_profit_distance

        elif side == "sell":
            stop_loss_price = reference_price + stop_distance
            take_profit_price = reference_price - take_profit_distance

        else:
            raise ValueError(f"Invalid side={side}. Expected buy or sell.")

        stop_loss_price = float(
            self.exchange.price_to_precision(symbol, stop_loss_price)
        )

        take_profit_price = float(
            self.exchange.price_to_precision(symbol, take_profit_price)
        )

        return stop_loss_price, take_profit_price

    def _calculate_position_size(
        self,
        symbol: str,
        equity: float,
        reference_price: float,
        stop_loss_price: float,
    ) -> float:
        stop_distance = abs(reference_price - stop_loss_price)

        if stop_distance <= 0:
            raise ValueError(f"Invalid stop distance for symbol={symbol}")

        risk_amount = equity * self.risk_per_trade_pct

        raw_size_by_risk = risk_amount / stop_distance

        max_notional = equity * self.max_position_notional_pct
        max_size_by_notional = max_notional / reference_price

        final_size = min(raw_size_by_risk, max_size_by_notional)

        market = self.exchange.market(symbol)

        min_amount = (
            market.get("limits", {})
            .get("amount", {})
            .get("min")
        )

        if min_amount is not None:
            min_amount = float(min_amount)

            if final_size < min_amount:
                logging.warning(
                    f"{symbol} | SIZE BELOW MINIMUM | "
                    f"calculated={final_size} | min={min_amount} | "
                    f"using minimum"
                )

                final_size = min_amount

        final_size = float(
            self.exchange.amount_to_precision(symbol, final_size)
        )

        notional = final_size * reference_price

        logging.info(
            f"{symbol} | POSITION SIZE | equity={equity} | "
            f"risk_amount={risk_amount} | stop_distance={stop_distance} | "
            f"size={final_size} | notional={notional}"
        )

        return final_size

    def _calculate_protected_limit_price(self, symbol: str, side: str) -> float:
        ticker = self.exchange.fetch_ticker(symbol)

        bid = ticker.get("bid")
        ask = ticker.get("ask")
        last = ticker.get("last")

        if side == "buy":
            base_price = ask or last

            if base_price is None:
                raise ValueError(f"No ask/last price for symbol={symbol}")

            limit_price = float(base_price) * (1 + self.max_slippage_pct)

        elif side == "sell":
            base_price = bid or last

            if base_price is None:
                raise ValueError(f"No bid/last price for symbol={symbol}")

            limit_price = float(base_price) * (1 - self.max_slippage_pct)

        else:
            raise ValueError(f"Invalid side={side}")

        return float(
            self.exchange.price_to_precision(symbol, limit_price)
        )

    # ======================================================
    # UTIL
    # ======================================================

    def _to_float(self, value: Any, default: float = 0.0) -> float:
        try:
            if value is None or value == "":
                return default
            return float(value)
        except Exception:
            return default