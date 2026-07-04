import time


class ExecutionReconciliationLoop:
    def __init__(self, exchange, tracker, interval_sec: int = 10):
        self.exchange = exchange
        self.tracker = tracker
        self.interval_sec = interval_sec
        self.running = False

    # -----------------------------
    # START LOOP
    # -----------------------------

    def start(self):
        self.running = True

        while self.running:
            try:
                self.reconcile()
                time.sleep(self.interval_sec)

            except Exception as e:
                print("[RECONCILIATION ERROR]", str(e))
                time.sleep(self.interval_sec)

    def stop(self):
        self.running = False

    # -----------------------------
    # MAIN LOGIC
    # -----------------------------

    def reconcile(self):
        """
        Sync local execution state with Bybit reality
        """

        # 1. fetch real open orders / positions
        try:
            open_orders = self._fetch_open_orders()
        except Exception:
            open_orders = {}

        # 2. load local active executions
        local_active = self.tracker.get_active()

        local_map = {
            r.exchange_order_id: r
            for r in local_active
            if r.exchange_order_id is not None
        }

        # -----------------------------
        # CASE 1: ORDER SENT LOCALLY BUT NOT ON EXCHANGE
        # -----------------------------

        for record in local_active:

            # INTENT that was never sent properly
            if record.status == "INTENT":
                continue

            if record.exchange_order_id and record.exchange_order_id not in open_orders:

                # assume filled or canceled (unknown state → fail-safe)
                self.tracker.mark_failed(record.intent_id)

                print(f"[RECONCILE] Missing order -> FAILED {record.intent_id}")

        # -----------------------------
        # CASE 2: ORDERS ON EXCHANGE NOT IN LOCAL (rare but critical)
        # -----------------------------

        for order_id, order in open_orders.items():

            if order_id not in local_map:

                # unknown external order → register safety entry
                self.tracker.register_intent(
                    intent_id=f"external-{order_id}",
                    symbol=order["symbol"],
                    side=order["side"],
                    size=order["size"],
                )

                self.tracker.mark_sent(
                    intent_id=f"external-{order_id}",
                    order_id=order_id,
                )

                print(f"[RECONCILE] External order recovered: {order_id}")

        # -----------------------------
        # CASE 3: CONFIRM FILLED ORDERS
        # -----------------------------

        for order_id, order in open_orders.items():

            status = order.get("status")

            if status in ["closed", "filled"]:
                rec = local_map.get(order_id)

                if rec:
                    self.tracker.mark_filled(rec.intent_id)

                    print(f"[RECONCILE] FILLED {rec.intent_id}")

    # -----------------------------
    # EXCHANGE ADAPTER
    # -----------------------------

    def _fetch_open_orders(self):
        """
        Normalize Bybit orders into simple dict
        """

        orders = self.exchange.fetch_open_orders()

        result = {}

        for o in orders:
            order_id = o.get("id")

            result[order_id] = {
                "symbol": o.get("symbol"),
                "side": o.get("side"),
                "size": o.get("amount"),
                "status": o.get("status"),
            }

        return result