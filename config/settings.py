from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict


BASE_DIR = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    # ======================================================
    # MODE
    # ======================================================

    trading_mode: str = "TESTNET"

    # ======================================================
    # BYBIT API KEYS
    # ======================================================

    bybit_testnet_api_key: str = ""
    bybit_testnet_api_secret: str = ""

    bybit_demo_api_key: str = ""
    bybit_demo_api_secret: str = ""

    bybit_live_api_key: str = ""
    bybit_live_api_secret: str = ""

    # ======================================================
    # SYMBOLS / MARKET
    # ======================================================

    trading_symbols: str = "BTC/USDT:USDT,ETH/USDT:USDT"

    default_symbol: str = "BTC/USDT:USDT"
    default_timeframe: str = "1m"

    enable_rate_limit: bool = True
    log_level: str = "INFO"

    orderbook_depth: int = 20
    loop_interval_seconds: int = 2

    # ======================================================
    # EXCHANGE SETUP
    # ======================================================

    default_leverage: int = 1
    max_time_drift_ms: int = 1500

    # ======================================================
    # DEMO REALISM
    # ======================================================
    # Если 0 — используется реальный equity с Bybit Demo.
    # Если > 0 — бот рассчитывает размер позиции как будто капитал равен
    # этому значению. Для честного теста под будущий депозит $500:
    # SIMULATED_EQUITY_USDT=500

    simulated_equity_usdt: float = 500.0

    # ======================================================
    # RISK ENGINE
    # ======================================================

    max_open_positions: int = 2
    max_daily_loss_usdt: float = 15.0
    max_total_exposure_pct: float = 0.30
    max_symbol_exposure_pct: float = 0.15
    max_used_margin_pct: float = 0.50
    min_equity_usdt: float = 100.0

    stop_after_failed_executions: int = 5

    kill_switch_file: str = "STOP_TRADING.flag"

    # ======================================================
    # POSITION SIZING
    # ======================================================

    risk_per_trade_pct: float = 0.002
    max_position_notional_pct: float = 0.05

    # ======================================================
    # EXECUTION
    # ======================================================

    order_type: str = "limit"
    max_slippage_pct: float = 0.0005

    atr_timeframe: str = "1m"
    atr_period: int = 14
    atr_sl_multiplier: float = 2.0
    atr_tp_multiplier: float = 3.5

    execution_verify_delay_seconds: float = 1.0
    execution_verify_retries: int = 3

    # ======================================================
    # SYSTEM LOOP
    # ======================================================

    heartbeat_interval_seconds: int = 60
    protection_audit_interval_seconds: int = 60
    status_log_interval_seconds: int = 900

    max_consecutive_loop_errors: int = 5

    # ======================================================
    # DATABASE
    # ======================================================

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
    def symbols(self) -> list[str]:
        return [
            symbol.strip()
            for symbol in self.trading_symbols.split(",")
            if symbol.strip()
        ]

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