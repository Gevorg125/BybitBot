import logging
from dataclasses import dataclass
from typing import Optional

from config.settings import settings
from exchange.exchange_factory import ExchangeFactory


@dataclass
class ProtectionOrders:
    take_profit: Optional[float] = None
    stop_loss: Optional[float] = None
    take_profit_order_id: Optional[str] = None
    stop_loss_order_id: Optional[str] = None


def to_float(value, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except Exception:
        return default


def fetch_positions(exchange, symbols: list[str]) -> list[dict]:
    result = []

    try:
        positions = exchange.fetch_positions()

        for position in positions:
            if position.get("symbol") in symbols:
                result.append(position)

        return result

    except Exception as e:
        print(f"Bulk positions fetch failed, fallback per symbol: {e}")

    for symbol in symbols:
        try:
            positions = exchange.fetch_positions([symbol])
            result.extend(positions)
        except Exception as e:
            print(f"{symbol}: could not fetch positions: {e}")

    return result


def is_active_position(position: dict) -> bool:
    contracts = to_float(position.get("contracts"))
    return contracts != 0


def get_active_positions(exchange, symbols: list[str]) -> list[dict]:
    positions = fetch_positions(exchange, symbols)

    return [
        position for position in positions
        if is_active_position(position)
    ]


def get_open_orders(exchange, symbol: str) -> list[dict]:
    try:
        return exchange.fetch_open_orders(symbol)
    except Exception as e:
        print(f"{symbol}: could not fetch open orders: {e}")
        return []


def is_take_profit_order(order: dict) -> bool:
    info = order.get("info") or {}

    stop_order_type = str(info.get("stopOrderType") or "").lower()
    create_type = str(info.get("createType") or "").lower()

    return (
        "takeprofit" in stop_order_type
        or "takeprofit" in create_type
        or order.get("takeProfitPrice") is not None
    )


def is_stop_loss_order(order: dict) -> bool:
    info = order.get("info") or {}

    stop_order_type = str(info.get("stopOrderType") or "").lower()
    create_type = str(info.get("createType") or "").lower()

    return (
        "stoploss" in stop_order_type
        or "stoploss" in create_type
        or order.get("stopLossPrice") is not None
    )


def is_reduce_only(order: dict) -> bool:
    info = order.get("info") or {}

    value = order.get("reduceOnly")

    if value is None:
        value = info.get("reduceOnly")

    if isinstance(value, bool):
        return value

    return str(value).lower() == "true"


def get_trigger_price(order: dict) -> Optional[float]:
    info = order.get("info") or {}

    value = (
        order.get("triggerPrice")
        or order.get("stopPrice")
        or order.get("takeProfitPrice")
        or order.get("stopLossPrice")
        or info.get("triggerPrice")
    )

    if value is None:
        return None

    return to_float(value, default=None)


def get_trigger_by(order: dict) -> str:
    info = order.get("info") or {}

    value = (
        order.get("triggerBy")
        or info.get("triggerBy")
        or info.get("tpTriggerBy")
        or info.get("slTriggerBy")
        or ""
    )

    return str(value)


def get_protection_orders(exchange, symbol: str) -> ProtectionOrders:
    protection = ProtectionOrders()

    orders = get_open_orders(exchange, symbol)

    for order in orders:
        if not is_reduce_only(order):
            continue

        order_id = order.get("id") or (order.get("info") or {}).get("orderId")
        trigger_price = get_trigger_price(order)

        if is_take_profit_order(order):
            protection.take_profit = trigger_price
            protection.take_profit_order_id = order_id

        if is_stop_loss_order(order):
            protection.stop_loss = trigger_price
            protection.stop_loss_order_id = order_id

    return protection


def protection_status(protection: ProtectionOrders) -> str:
    if protection.take_profit and protection.stop_loss:
        return "OK"

    if protection.take_profit and not protection.stop_loss:
        return "MISSING_STOP_LOSS"

    if protection.stop_loss and not protection.take_profit:
        return "MISSING_TAKE_PROFIT"

    return "NO_PROTECTION"


def print_balance(exchange):
    balance = exchange.fetch_balance()

    usdt_free = balance.get("free", {}).get("USDT")
    usdt_used = balance.get("used", {}).get("USDT")
    usdt_total = balance.get("total", {}).get("USDT")

    print("\n========== BALANCE ==========")
    print(f"USDT total: {usdt_total}")
    print(f"USDT free:  {usdt_free}")
    print(f"USDT used:  {usdt_used}")

    if settings.simulated_equity_usdt and settings.simulated_equity_usdt > 0:
        print(f"Bot simulated equity: {settings.simulated_equity_usdt}")


def print_positions(exchange, symbols: list[str]):
    print("\n========== POSITIONS ==========")

    active_positions = get_active_positions(exchange, symbols)

    if not active_positions:
        print("No active futures positions.")
        return

    for position in active_positions:
        symbol = position.get("symbol")
        side = position.get("side")
        contracts = position.get("contracts")
        entry_price = to_float(position.get("entryPrice"))
        mark_price = to_float(position.get("markPrice"))
        unrealized_pnl = position.get("unrealizedPnl")
        leverage = position.get("leverage")

        protection = get_protection_orders(exchange, symbol)
        status = protection_status(protection)

        print("------------------------------------")
        print(f"symbol:            {symbol}")
        print(f"side:              {side}")
        print(f"contracts:         {contracts}")
        print(f"entryPrice:        {entry_price}")
        print(f"markPrice:         {mark_price}")
        print(f"unrealizedPnl:     {unrealized_pnl}")
        print(f"leverage:          {leverage}")
        print(f"takeProfit:        {protection.take_profit}")
        print(f"stopLoss:          {protection.stop_loss}")
        print(f"protectionStatus:  {status}")

        if status != "OK":
            print("WARNING: position protection is not complete!")


def print_open_orders_summary(exchange, symbols: list[str]):
    print("\n========== OPEN ORDERS SUMMARY ==========")

    for symbol in symbols:
        orders = get_open_orders(exchange, symbol)

        take_profit_count = 0
        stop_loss_count = 0
        other_count = 0
        mark_price_count = 0

        for order in orders:
            if is_take_profit_order(order):
                take_profit_count += 1
            elif is_stop_loss_order(order):
                stop_loss_count += 1
            else:
                other_count += 1

            if get_trigger_by(order).lower() == "markprice":
                mark_price_count += 1

        print(
            f"{symbol}: total={len(orders)} | "
            f"TP={take_profit_count} | "
            f"SL={stop_loss_count} | "
            f"other={other_count} | "
            f"MarkPrice={mark_price_count}"
        )


def main():
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    symbols = settings.symbols

    print("====================================")
    print("   BYBIT ACCOUNT DIAGNOSTIC")
    print("====================================")
    print(f"TRADING MODE: {settings.mode}")
    print("MARKET TYPE:  USDT PERPETUAL FUTURES")
    print("SYMBOLS:")
    for symbol in symbols:
        print(f" - {symbol}")
    print("====================================")

    exchange = ExchangeFactory.create()

    print_balance(exchange)
    print_positions(exchange, symbols)
    print_open_orders_summary(exchange, symbols)


if __name__ == "__main__":
    main()