import logging

from core.execution_engine import ExecutionEngine
from core.risk_engine import RiskEngine


class EmergencyManager:
    """
    Единая точка аварийных действий.

    RiskEngine решает, что система должна быть остановлена.
    ExecutionEngine умеет технически закрывать позиции.
    EmergencyManager связывает эти два слоя, чтобы main.py/run_trading.py
    не дергал execution_engine хаотично напрямую.
    """

    def __init__(
        self,
        risk_engine: RiskEngine,
        execution_engine: ExecutionEngine,
    ):
        self.risk_engine = risk_engine
        self.execution_engine = execution_engine

    def flatten_and_kill(self, symbols: list[str], reason: str):
        logging.critical(f"EMERGENCY MANAGER STARTED | reason={reason}")

        self.risk_engine.kill(reason)

        try:
            self.execution_engine.emergency_flatten(symbols)
        except Exception as e:
            logging.critical(
                f"EMERGENCY MANAGER | emergency_flatten failed | error={e}"
            )
            raise

        logging.critical("EMERGENCY MANAGER FINISHED")