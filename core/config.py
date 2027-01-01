"""Environment-backed configuration."""
from functools import lru_cache
from pathlib import Path
from dotenv import load_dotenv
import os

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")


def env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


class Settings:
    APP_NAME = "Agent C1"
    APP_HOST = os.getenv("APP_HOST", "0.0.0.0")
    APP_PORT = int(os.getenv("APP_PORT", 8000))
    MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/")
    MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "agent_c1")
    MONGO_WEBHOOK_COLLECTION = os.getenv("MONGO_WEBHOOK_COLLECTION", "tradingview_webhook_daily")
    MONGO_API_ERRORS_COLLECTION = os.getenv("MONGO_API_ERRORS_COLLECTION", "api_processing_errors_daily")

    INSTRUMENT_SEARCH_BASE_URL = os.getenv("INSTRUMENT_SEARCH_BASE_URL", "https://ng7.up.railway.app")
    INSTRUMENT_SEARCH_API_KEY = os.getenv("INSTRUMENT_SEARCH_API_KEY", "")
    INSTRUMENT_SEARCH_TIMEOUT_SECONDS = float(os.getenv("INSTRUMENT_SEARCH_TIMEOUT_SECONDS", "20"))
    UPSTOX_ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", "")

    # Exact 1-minute candle completion and retry policy (seconds).
    CANDLE_COMPLETION_GRACE_SECONDS = max(0.0, float(os.getenv("CANDLE_COMPLETION_GRACE_SECONDS", "10")))
    CANDLE_FETCH_RETRY_INTERVAL_SECONDS = max(0.1, float(os.getenv("CANDLE_FETCH_RETRY_INTERVAL_SECONDS", "5")))
    CANDLE_FETCH_RETRY_TIMEOUT_SECONDS = max(0.0, float(os.getenv("CANDLE_FETCH_RETRY_TIMEOUT_SECONDS", "60")))

    # Shared Sandbox host; future order/exit endpoints can use this base URL.
    SANDBOX_ORDER_URL = os.getenv("SANDBOX_ORDER_URL", "https://sandbox.novag7.in").rstrip("/")
    SANDBOX_API_TOKEN = os.getenv("SANDBOX_API_TOKEN", "")
    # Explicit opt-in: order placement stays disabled unless this flag is true.
    SANDBOX_ORDERS_ENABLED = env_bool("SANDBOX_ORDERS_ENABLED", False)
    SANDBOX_ORDER_LOT = int(os.getenv("SANDBOX_ORDER_LOT", "1"))
    SANDBOX_ORDER_TAG_PREFIX = os.getenv("SANDBOX_ORDER_TAG_PREFIX", "alert").strip() or "alert"
    SANDBOX_ORDER_TIMEOUT_SECONDS = float(os.getenv("SANDBOX_ORDER_TIMEOUT_SECONDS", "15"))
    MONGO_ORDER_COLLECTION = os.getenv("MONGO_ORDER_COLLECTION", "sandbox_order_placements")

    # When true, each parsed payload and its request metadata are appended to
    # the date's raw_requests array. The original HTTP body is never persisted.
    SAVE_RAW_WEBHOOK_DATA = env_bool("SAVE_RAW_WEBHOOK_DATA", True)

    TEMPLATES = ROOT / "templates"
    STATIC = ROOT / "static"


@lru_cache
def get_settings():
    return Settings()


settings = get_settings()
