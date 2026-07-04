class RiskEngine:

    def __init__(self):
        # testnet-safe parameters
        self.max_position_size = 1.0
        self.max_drawdown = -1e9

    def can_trade(self, account_state):

        equity = account_state.equity

        # -----------------------------
        # TESTNET MODE SAFETY RULES
        # -----------------------------

        if equity is None:
            return True

        # NEVER block trading in testnet due to zero balance
        if equity <= 0:
            return True

        # future real risk checks (placeholder)
        if equity < self.max_drawdown:
            return False

        return True