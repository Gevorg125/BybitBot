from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict


BASE_DIR = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    trading_mode: str = "TESTNET"

    bybit_testnet_api_key: str = ""
    bybit_testnet_api_secret: str = ""

    bybit_demo_api_key: str = ""
    bybit_demo_api_secret: str = ""

    bybit_live_api_key: str = ""
    bybit_live_api_secret: str = ""

    default_symbol: str = "BTC/USDT"
    default_timeframe: str = "1m"
    default_order_size: float = 0.001

    enable_rate_limit: bool = True
    log_level: str = "INFO"

    max_open_positions: int = 3
    max_risk_per_trade: float = 0.02
    max_daily_loss: float = 25.0

    order_type: str = "market"
    default_leverage: int = 1

    orderbook_depth: int = 20
    loop_interval_seconds: int = 2

    sqlite_database: str = "data/trading.db"

    model_config = SettingsConfigDict(
        env_file=BASE_DIR / ".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    @property
    def mode(self) -> str:
        return self.trading_mode.upper().strip()

    @property
    def bybit_api_key(self) -> str:
        if self.mode == "TESTNET":
            return self.bybit_testnet_api_key
        if self.mode == "DEMO":
            return self.bybit_demo_api_key
        if self.mode == "LIVE":
            return self.bybit_live_api_key
        raise ValueError(f"Unknown TRADING_MODE: {self.trading_mode}")

    @property
    def bybit_api_secret(self) -> str:
        if self.mode == "TESTNET":
            return self.bybit_testnet_api_secret
        if self.mode == "DEMO":
            return self.bybit_demo_api_secret
        if self.mode == "LIVE":
            return self.bybit_live_api_secret
        raise ValueError(f"Unknown TRADING_MODE: {self.trading_mode}")

    @property
    def bybit_testnet(self) -> bool:
        return self.mode == "TESTNET"

    def validate_exchange_credentials(self):
        if self.mode not in {"TESTNET", "DEMO", "LIVE"}:
            raise ValueError("TRADING_MODE must be TESTNET, DEMO, or LIVE")

        if not self.bybit_api_key:
            raise ValueError(f"Missing API key for TRADING_MODE={self.mode}")

        if not self.bybit_api_secret:
            raise ValueError(f"Missing API secret for TRADING_MODE={self.mode}")


settings = Settings()