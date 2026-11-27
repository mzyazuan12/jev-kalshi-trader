from __future__ import annotations

from dataclasses import dataclass
import os
from dotenv import load_dotenv

from .assets import DEFAULT_CRYPTO_SERIES

load_dotenv()


def _f(name: str, default: float) -> float:
    v = os.getenv(name)
    return float(v) if v not in (None, "") else default


def _i(name: str, default: int) -> int:
    v = os.getenv(name)
    return int(v) if v not in (None, "") else default


def _b(name: str, default: bool = False) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.strip().upper() in {"1", "TRUE", "YES", "ON"}


@dataclass(frozen=True)
class Settings:
    # OpenRouter / TypeSafe Jev
    openrouter_api_key: str = os.getenv("OPENROUTER_API_KEY", "")
    jev_model: str = os.getenv("JEV_MODEL", "typesafe/jev-1.13")
    jev_weight: float = _f("JEV_WEIGHT", 0.25)
    jev_max_calls_hour: int = _i("JEV_MAX_CALLS_HOUR", 0)
    jev_max_calls_day: int = _i("JEV_MAX_CALLS_DAY", 0)
    jev_parallelism: int = _i("JEV_PARALLELISM", 4)
    jev_fast_parallelism: int = _i("JEV_FAST_PARALLELISM", 8)
    jev_timeout_seconds: float = _f("JEV_TIMEOUT_SECONDS", 5.0)
    jev_min_call_interval_seconds: float = _f("JEV_MIN_CALL_INTERVAL_SECONDS", 10.0)
    jev_min_market_interval_seconds: float = _f("JEV_MIN_MARKET_INTERVAL_SECONDS", 30.0)
    jev_max_cost_day: float = _f("JEV_MAX_COST_DAY", 0.25)
    jev_est_cost_per_million_input: float = _f("JEV_EST_COST_PER_MILLION_INPUT", 0.042)

    # Production Kalshi only.
    kalshi_api_key_id: str = os.getenv("KALSHI_API_KEY_ID", "")
    kalshi_private_key_path: str = os.getenv("KALSHI_PRIVATE_KEY_PATH", "")
    kalshi_subaccount: int = _i("KALSHI_SUBACCOUNT", 0)
    enable_live_trading: bool = os.getenv("ENABLE_LIVE_TRADING", "NO") == "I_UNDERSTAND"
    autobot_arm: str = os.getenv("AUTOBOT_ARM", "")

    # Conservative local token-bucket governor. This is intentionally below
    # common Kalshi account limits and prevents request bursts from the UI + bot.
    kalshi_read_rps: float = _f("KALSHI_READ_RPS", 5.0)
    kalshi_write_rps: float = _f("KALSHI_WRITE_RPS", 2.0)
    kalshi_429_max_retries: int = _i("KALSHI_429_MAX_RETRIES", 8)
    kalshi_429_backoff_base: float = _f("KALSHI_429_BACKOFF_BASE", 0.35)

    # Only these crypto series are queried. Missing series are ignored.
    crypto_series: str = os.getenv(
        "CRYPTO_SERIES",
        ",".join(DEFAULT_CRYPTO_SERIES),
    )
    enable_hourly_thresholds: bool = _b("ENABLE_HOURLY_THRESHOLDS", True)
    max_market_horizon_minutes: int = _i("MAX_MARKET_HORIZON_MINUTES", 90)

    # Timing. Discovery is much slower than quote/position monitoring.
    market_discovery_seconds: int = _i("MARKET_DISCOVERY_SECONDS", 20)
    candidate_refresh_seconds: int = _i("CANDIDATE_REFRESH_SECONDS", 5)
    position_poll_seconds: float = _f("POSITION_POLL_SECONDS", 2.0)
    model_ttl_seconds: int = _i("MODEL_TTL_SECONDS", 180)
    model_refresh_move_bps: float = _f("MODEL_REFRESH_MOVE_BPS", 18.0)
    models_per_discovery_cycle: int = _i("MODELS_PER_DISCOVERY_CYCLE", 12)
    analysis_workers: int = _i("ANALYSIS_WORKERS", 12)

    # Signal gates. Runtime UI settings may make these stricter, never looser
    # than basic execution sanity checks inside the engine.
    # 2pp is the edge that remains after the fee and spread penalties in gate().
    min_robust_edge: float = _f("MIN_ROBUST_EDGE", 0.020)
    max_spread: float = _f("MAX_SPREAD", 0.10)
    # Asks under 8¢ are one-tick lottery tickets. The 4¢ NO book lost money in size.
    min_ask: float = _f("MIN_ASK", 0.08)
    max_ask: float = _f("MAX_ASK", 0.92)
    min_seconds_to_close: int = _i("MIN_SECONDS_TO_CLOSE", 35)
    max_seconds_to_close: int = _i("MAX_SECONDS_TO_CLOSE", 3600)
    min_visible_depth_contracts: float = _f("MIN_VISIBLE_DEPTH_CONTRACTS", 1.0)
    min_price_points: int = _i("MIN_PRICE_POINTS", 25)


    # Active swing/scalp strategy. This is separate from the settlement-value strategy.
    enable_swing_strategy: bool = _b("ENABLE_SWING_STRATEGY", True)
    swing_min_edge: float = _f("SWING_MIN_EDGE", 0.012)
    swing_slippage_reserve: float = _f("SWING_SLIPPAGE_RESERVE", 0.005)
    swing_max_spread: float = _f("SWING_MAX_SPREAD", 0.08)
    swing_min_probability: float = _f("SWING_MIN_PROBABILITY", 0.58)
    swing_target_move: float = _f("SWING_TARGET_MOVE", 0.12)
    swing_stop_move: float = _f("SWING_STOP_MOVE", 0.05)
    swing_max_hold_seconds: int = _i("SWING_MAX_HOLD_SECONDS", 240)
    threshold_max_seconds_to_close: int = _i("THRESHOLD_MAX_SECONDS_TO_CLOSE", 3600)
    fifteen_max_seconds_to_close: int = _i("FIFTEEN_MAX_SECONDS_TO_CLOSE", 895)

    # Quant model.
    monte_carlo_paths: int = _i("MONTE_CARLO_PATHS", 12000)
    kalshi_fee_coeff: float = _f("KALSHI_FEE_COEFF", 0.07)

    # Persistent state.
    db_path: str = os.getenv("CRYPTO_BOT_DB_PATH", "data/crypto_autobot.sqlite3")

    @property
    def kalshi_base_url(self) -> str:
        return "https://external-api.kalshi.com"

    @property
    def live_fully_armed(self) -> bool:
        return (
            bool(self.kalshi_api_key_id)
            and bool(self.kalshi_private_key_path)
            and self.enable_live_trading
            and self.autobot_arm == "I_ACCEPT_REAL_MONEY_RISK"
        )

    @property
    def series_list(self) -> list[str]:
        return [x.strip().upper() for x in self.crypto_series.split(",") if x.strip()]


SETTINGS = Settings()
