import time
import logging


class Orchestrator:
    def __init__(
        self,
        market_engine,
        feature_engine,
        strategy_engine,
        portfolio_engine,
        risk_engine,
        execution_engine,
        ledger,
        account_state_provider,
    ):
        self.market = market_engine
        self.features = feature_engine
        self.strategy = strategy_engine
        self.portfolio = portfolio_engine
        self.risk = risk_engine
        self.execution = execution_engine
        self.ledger = ledger
        self.account_state_provider = account_state_provider

        self.running = False

        logging.basicConfig(level=logging.INFO)

    # -----------------------------
    # START SYSTEM
    # -----------------------------

    def start(self, symbols, interval=1.0):
        self.running = True

        logging.info("Orchestrator started")

        while self.running:
            try:
                self._cycle(symbols)
                time.sleep(interval)

            except Exception as e:
                logging.error(f"Orchestrator crash: {e}")
                time.sleep(1)

    # -----------------------------
    # STOP SYSTEM
    # -----------------------------

    def stop(self):
        self.running = False

    # -----------------------------
    # SINGLE CYCLE (CORE LOGIC)
    # -----------------------------

    def _cycle(self, symbols):

        # 1. UPDATE MARKET STATE (already running async/polling)
        account_state = self.account_state_provider()

        # 2. RISK CHECK (GLOBAL GATE)
        if not self.risk.can_trade(account_state):
            logging.warning("Risk engine blocked trading")
            return

        for symbol in symbols:

            # -----------------------------
            # FEATURE ENGINE
            # -----------------------------

            fv = self.features.build_features(symbol)
            if not fv:
                continue

            # -----------------------------
            # STRATEGY ENGINE
            # -----------------------------

            signal, confidence = self.strategy.evaluate_symbol(fv)

            if signal is None:
                continue

            # -----------------------------
            # PORTFOLIO ENGINE
            # -----------------------------

            intent = self.portfolio.build_position(
                feature_vector=fv,
                signal=signal,
                confidence=confidence,
            )

            if not intent:
                continue

            # -----------------------------
            # RISK GATE (per trade check)
            # -----------------------------

            if not self.risk.can_trade(account_state):
                logging.warning("Trade blocked by risk gate")
                continue

            # -----------------------------
            # EXECUTION
            # -----------------------------

            result = self.execution.execute(intent)

            # -----------------------------
            # LEDGER
            # -----------------------------

            if result and result.get("success"):
                self.ledger.record_trade(
                    symbol=intent.symbol,
                    pnl=0.0,
                    meta={
                        "side": intent.side,
                        "size": intent.size,
                        "execution_id": result.get("order_id"),
                    },
                )

        # end cycle