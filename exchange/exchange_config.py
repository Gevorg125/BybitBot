from dataclasses import dataclass

from config.settings import settings
from exchange.exchange_modes import TradingMode


@dataclass(frozen=True)
class ExchangeConfig:
    mode: TradingMode
    api_key: str
    api_secret: str
    enable_rate_limit: bool
    default_type: str = "swap"
    default_sub_type: str = "linear"
    recv_window: int = 10000

    @classmethod
    def from_settings(cls) -> "ExchangeConfig":
        mode = TradingMode.from_value(settings.mode)

        api_key = settings.bybit_api_key
        api_secret = settings.bybit_api_secret

        if not api_key:
            raise ValueError(f"Missing Bybit API key for mode={mode.value}")

        if not api_secret:
            raise ValueError(f"Missing Bybit API secret for mode={mode.value}")

        return cls(
            mode=mode,
            api_key=api_key,
            api_secret=api_secret,
            enable_rate_limit=settings.enable_rate_limit,
        )

    @property
    def is_testnet(self) -> bool:
        return self.mode == TradingMode.TESTNET

    @property
    def is_demo(self) -> bool:
        return self.mode == TradingMode.DEMO

    @property
    def is_live(self) -> bool:
        return self.mode == TradingMode.LIVE