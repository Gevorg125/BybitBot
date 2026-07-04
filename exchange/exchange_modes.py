from enum import Enum


class TradingMode(str, Enum):
    TESTNET = "TESTNET"
    DEMO = "DEMO"
    LIVE = "LIVE"

    @classmethod
    def from_value(cls, value: str) -> "TradingMode":
        normalized = value.strip().upper()

        for mode in cls:
            if mode.value == normalized:
                return mode

        raise ValueError(
            f"Invalid TRADING_MODE={value}. "
            f"Allowed values: TESTNET, DEMO, LIVE"
        )