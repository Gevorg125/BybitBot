from persistence.sqlite_db import SQLiteDB
from persistence.migrations import Migrations
from persistence.event_store import EventStore, create_event


def main():
    db = SQLiteDB("data/events.db")

    migrations = Migrations(db)
    migrations.run()

    store = EventStore(db)

    event = create_event(
        "ORDER_CREATED",
        {"symbol": "BTC/USDT", "side": "buy", "size": 0.01},
    )

    store.append(event)

    events = store.get_all()

    print("Total events:", len(events))
    print(events[-1])


if __name__ == "__main__":
    main()