import time


class PositionGuard:

    def __init__(self):
        # symbol -> last trade timestamp
        self.last_trade_time = {}

        # symbol -> position state
        self.positions = {}

        # cooldown seconds between entries
        self.cooldown = 60

    def can_enter(self, symbol: str, side: str):

        now = time.time()

        # -----------------------------
        # 1. COOLDOWN CHECK
        # -----------------------------
        if symbol in self.last_trade_time:
            if now - self.last_trade_time[symbol] < self.cooldown:
                return False

        # -----------------------------
        # 2. POSITION CHECK
        # -----------------------------
        if symbol in self.positions:
            pos = self.positions[symbol]

            # already in same direction → block
            if pos == side:
                return False

        return True

    def register_trade(self, symbol: str, side: str):

        self.last_trade_time[symbol] = time.time()
        self.positions[symbol] = side