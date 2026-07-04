from exchange.bybit_client import create_exchange
from core.account_state import AccountStateTracker


def main():
    exchange = create_exchange()

    tracker = AccountStateTracker(exchange)

    state = tracker.sync(force=True)

    print("Total balance:", state.total_balance)
    print("Available balance:", state.available_balance)
    print("Used margin:", state.used_margin)


if __name__ == "__main__":
    main()