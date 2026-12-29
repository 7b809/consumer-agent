import json
import requests
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pymongo import DESCENDING, MongoClient

from core.config import settings
from core.logger import get_logger, log_safe_error

logger = get_logger(__file__)
IST = ZoneInfo("Asia/Kolkata")


def normalize_underlying(value):
    """Normalize TradingView and Upstox index names for safe matching."""
    normalized = "".join(ch for ch in str(value or "").upper() if ch.isalnum())
    aliases = {
        "NIFTY50": "NIFTY",
        "NIFTY": "NIFTY",
        "SENSEX": "SENSEX",
    }
    return aliases.get(normalized, normalized)


def build_instrument_search_query(calc_strike):
    """Convert values such as 25400_CE into the search API query 25400 CE."""
    if not isinstance(calc_strike, str):
        raise ValueError("calc_strike is missing or invalid")
    value = calc_strike.strip().upper()
    parts = value.rsplit("_", 1)
    if len(parts) != 2 or parts[1] not in {"CE", "PE"}:
        raise ValueError("calc_strike must use STRIKE_CE or STRIKE_PE format")
    strike = parts[0].strip()
    if not strike or not strike.replace(".", "", 1).isdigit():
        raise ValueError("calc_strike contains an invalid strike")
    return f"{strike} {parts[1]}"


def compact_selected_instrument(instrument):
    """Return only the instrument fields required by downstream trading workflows."""
    if not isinstance(instrument, dict):
        return None

    allowed_fields = (
        "instrument_key",
        "trading_symbol",
        "name",
        "exchange",
        "expiry",
        "instrument_type",
        "strike_price",
        "lot_size",
        "underlying_key",
    )
    return {
        field: instrument[field]
        for field in allowed_fields
        if field in instrument
    }


def search_instrument_for_webhook(row, metadata):
    """Search Upstox and retain a compact instrument record for the matching underlying."""
    calc_strike = row.get("calc_strike")
    symbol = metadata.get("symbol", row.get("symbol"))
    try:
        query = build_instrument_search_query(calc_strike)
        symbol_text = str(symbol or "").strip().upper()
        underlying = symbol_text.split(":")[-1].strip()
        expected_underlying = normalize_underlying(underlying)
        if expected_underlying not in {"NIFTY", "SENSEX"}:
            return {
                "status": "error",
                "query": query,
                "underlying_symbol": underlying or None,
                "error_code": "unsupported_underlying",
            }

        api_key = settings.INSTRUMENT_SEARCH_API_KEY.strip()
        if not api_key:
            raise RuntimeError("Instrument search API key is not configured")

        base_url = settings.INSTRUMENT_SEARCH_BASE_URL.rstrip("/")
        endpoint = f"{base_url}/api/upstox/search"
        response = requests.get(
            endpoint,
            headers={
                "Accept": "application/json",
                "X-API-Key": api_key,
            },
            params={"query": query, "records": 30, "page_number": 1},
            timeout=settings.INSTRUMENT_SEARCH_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        payload = response.json()
        results = payload.get("data", []) if isinstance(payload, dict) else []
        if not isinstance(results, list):
            raise ValueError("Instrument search response data is not a list")

        selected = next(
            (
                item for item in results
                if isinstance(item, dict)
                and normalize_underlying(item.get("underlying_symbol")) == expected_underlying
            ),
            None,
        )
        if selected is None:
            return {
                "status": "not_found",
                "query": query,
                "underlying_symbol": underlying,
                "selected_instrument": None,
            }

        return {
            "status": "success",
            "query": query,
            "underlying_symbol": underlying,
            "selected_instrument": compact_selected_instrument(selected),
        }
    except requests.RequestException as exc:
        log_safe_error(logger, "Instrument search HTTP request", exc, __file__)
        return {
            "status": "error",
            "query": locals().get("query"),
            "underlying_symbol": locals().get("underlying"),
            "error_code": "http_request_failed",
        }
    except (ValueError, RuntimeError, TypeError) as exc:
        log_safe_error(logger, "Instrument search processing", exc, __file__)
        return {
            "status": "error",
            "query": locals().get("query"),
            "underlying_symbol": locals().get("underlying"),
            "error_code": "invalid_configuration_or_response",
        }


client = None


def db():
    global client
    if client is None:
        client = MongoClient(
            settings.MONGO_URL,
            serverSelectionTimeoutMS=5000,
            tz_aware=True,
        )
        client.admin.command("ping")
        logger.info("MongoDB connected database=%s", settings.MONGO_DB_NAME)
    return client[settings.MONGO_DB_NAME]


def daily_webhook_collection():
    return db()[settings.MONGO_WEBHOOK_COLLECTION]


def daily_api_error_collection():
    return db()[settings.MONGO_API_ERRORS_COLLECTION]


def record_api_failure(request, exception, stage, status_code=500, request_id=None):
    """Best-effort append of an API failure to one document per IST date."""
    occurred_ist = current_ist()
    occurred_utc = occurred_ist.astimezone(timezone.utc)
    received_date = occurred_ist.date().isoformat()
    failure = {
        "failure_id": str(uuid4()),
        "request_id": request_id,
        "occurred_at": occurred_utc,
        "occurred_at_ist": occurred_ist.isoformat(),
        "http_method": getattr(request, "method", None),
        "request_path": str(getattr(getattr(request, "url", None), "path", "")),
        "stage": stage,
        "status_code": status_code,
        "exception_type": type(exception).__name__,
    }
    try:
        daily_api_error_collection().update_one(
            {"_id": received_date},
            {
                "$setOnInsert": {"received_date": received_date, "created_at": occurred_utc},
                "$set": {"last_failure_at": occurred_utc, "last_failure_at_ist": occurred_ist.isoformat()},
                "$inc": {"failure_count": 1},
                "$push": {"errors": failure},
            },
            upsert=True,
        )
        logger.error("API failure recorded request_id=%s date=%s stage=%s exception_type=%s status=%s",
                     request_id, received_date, stage, type(exception).__name__, status_code)
        if hasattr(request, "state"):
            request.state.api_failure_recorded = True
    except Exception as storage_exc:
        log_safe_error(logger, "API failure record persistence", storage_exc, __file__)
        logger.error("API failure could not be persisted request_id=%s stage=%s original_exception_type=%s",
                     request_id, stage, type(exception).__name__)


def connect_database():
    collection = daily_webhook_collection()
    collection.create_index(
        [("received_date", DESCENDING)],
        unique=True,
        name="unique_received_date",
    )
    logger.info(
        "Daily webhook collection ready raw_payload_storage=%s",
        settings.SAVE_RAW_WEBHOOK_DATA,
    )


def current_ist():
    return datetime.now(IST)


def update_daily_request_counters(received_date, received_utc, received_ist, increments):
    """Update daily totals even when a request is rejected before row storage."""
    daily_webhook_collection().update_one(
        {"_id": received_date},
        {
            "$setOnInsert": {"received_date": received_date, "created_at": received_utc},
            "$set": {
                "last_received_at": received_utc,
                "last_received_at_ist": received_ist.isoformat(),
                "raw_payload_storage_enabled": settings.SAVE_RAW_WEBHOOK_DATA,
            },
            "$inc": increments,
        },
        upsert=True,
    )


def normalize_webhook_payload(payload):
    """Return (metadata, row, payload_format) for supported webhook contracts."""
    if not isinstance(payload, dict):
        raise ValueError("Webhook JSON must be an object")

    # Current Pine contract: {"metadata": {...}, "row": {...}}.
    if "metadata" in payload or "row" in payload:
        metadata = payload.get("metadata")
        row = payload.get("row")
        if not isinstance(metadata, dict):
            raise ValueError("Webhook metadata must be a JSON object")
        if not isinstance(row, dict):
            raise ValueError("Webhook row must be a JSON object")
        return metadata, row, "metadata_row_v1"

    # Backward compatibility: {"source": ..., "rows": [{...}]}.
    rows = payload.get("rows")
    if not isinstance(rows, list):
        raise ValueError("Webhook must contain metadata+row or a rows array")
    if len(rows) != 1:
        raise ValueError("Exactly one signal row is required per webhook request")
    if not isinstance(rows[0], dict):
        raise ValueError("The single signal row must be a JSON object")

    legacy_metadata = {
        key: value for key, value in payload.items()
        if key != "rows"
    }
    return legacy_metadata, rows[0], "legacy_rows_v1"


def save_webhook_request(request, metadata, row, payload_format, request_id):
    """Append one flattened signal row while preserving nulls and dynamic keys."""
    received_ist = current_ist()
    received_utc = received_ist.astimezone(timezone.utc)
    received_date = received_ist.date().isoformat()

    request_entry = {
        "request_id": request_id,
        "received_at": received_utc,
        "received_at_ist": received_ist.isoformat(),
        "http_method": request.method,
        "request_path": request.url.path,
        "content_type": request.headers.get("content-type"),
        "parse_status": "valid_json",
        "payload_format": payload_format,
    }
    # Metadata is merged first so row fields take precedence on key collisions.
    # dict.update preserves explicit JSON null values and arbitrary date-suffixed keys.
    request_entry.update(metadata)
    request_entry.update(row)

    update = {
        "$setOnInsert": {"received_date": received_date, "created_at": received_utc},
        "$set": {
            "last_received_at": received_utc,
            "last_received_at_ist": received_ist.isoformat(),
            "raw_payload_storage_enabled": settings.SAVE_RAW_WEBHOOK_DATA,
        },
        "$inc": {"request_count": 1, "valid_json_count": 1, "total_rows_received": 1},
    }
    # Keep instrument resolution independently of raw payload storage so every
    # webhook has a persisted search outcome, even when raw storage is disabled.
    update["$push"] = {
        "instrument_searches": {
            "request_id": request_id,
            "received_at": received_utc,
            "received_at_ist": received_ist.isoformat(),
            "symbol": metadata.get("symbol", row.get("symbol")),
            "calc_strike": row.get("calc_strike"),
            "instrument_search": row.get("instrument_search"),
        }
    }
    if settings.SAVE_RAW_WEBHOOK_DATA:
        update["$push"]["raw_requests"] = request_entry

    daily_webhook_collection().update_one({"_id": received_date}, update, upsert=True)
    logger.info(
        "Webhook row appended request_id=%s date=%s format=%s row_index=%s "
        "calc_strike=%s pair=%s raw_saved=%s",
        request_id,
        received_date,
        payload_format,
        row.get("index", row.get("row_id")),
        row.get("calc_strike"),
        row.get("pair"),
        settings.SAVE_RAW_WEBHOOK_DATA,
    )
    return {
        "request_id": request_id,
        "document_id": received_date,
        "received_date": received_date,
        "stored_rows": 1 if settings.SAVE_RAW_WEBHOOK_DATA else 0,
        "raw_payload_saved": settings.SAVE_RAW_WEBHOOK_DATA,
        "payload_format": payload_format,
    }

@asynccontextmanager
async def lifespan(app):
    logger.info("Agent C1 startup initiated")
    try:
        connect_database()
    except Exception as exc:
        log_safe_error(logger, "Application startup database connection", exc, __file__)
        raise RuntimeError("Agent C1 startup failed: database unavailable") from None

    logger.info("Agent C1 started")
    yield

    if client:
        client.close()
        logger.info("MongoDB connection closed")
    logger.info("Agent C1 stopped")


app = FastAPI(
    title="Agent C1 TradingView Payload Collector",
    version="3.5.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def safe_exception_middleware(request: Request, call_next):
    try:
        response = await call_next(request)
        if response.status_code >= 400 and not getattr(request.state, "api_failure_recorded", False):
            record_api_failure(request, RuntimeError("API returned error response"),
                               "error_http_response", response.status_code)
        return response
    except Exception as exc:
        record_api_failure(request, exc, "unhandled_request_exception", 500)
        log_safe_error(logger, "Unhandled request error", exc, __file__)
        return JSONResponse(status_code=500, content={"detail": "Internal server error"})


app.mount("/static", StaticFiles(directory=str(settings.STATIC)), name="static")
templates = Jinja2Templates(directory=str(settings.TEMPLATES))


@app.post("/webhook/tradingview")
async def receive_tradingview_webhook(request: Request):
    request_id = str(uuid4())
    logger.info(
        "TradingView webhook received request_id=%s path=%s",
        request_id,
        request.url.path,
    )

    try:
        request_bytes = await request.body()
    except Exception as exc:
        record_api_failure(request, exc, "read_request_body", 400, request_id)
        log_safe_error(logger, "TradingView request body read", exc, __file__)
        raise HTTPException(
            status_code=400,
            detail="Unable to read request body",
        ) from None

    try:
        payload = json.loads(request_bytes)
    except (json.JSONDecodeError, UnicodeDecodeError) as parse_exc:
        record_api_failure(request, parse_exc, "parse_request_json", 400, request_id)
        try:
            received_ist = current_ist()
            update_daily_request_counters(
                received_ist.date().isoformat(),
                received_ist.astimezone(timezone.utc),
                received_ist,
                {"request_count": 1, "invalid_json_count": 1},
            )
        except Exception as exc:
            record_api_failure(request, exc, "persist_invalid_json_counters", 503, request_id)
            log_safe_error(logger, "Invalid JSON counter persistence", exc, __file__)
            raise HTTPException(status_code=503, detail="Webhook storage unavailable") from None

        logger.warning("Invalid JSON webhook rejected request_id=%s", request_id)
        raise HTTPException(
            status_code=400,
            detail="Invalid JSON; parse failure was recorded",
        ) from None

    metadata = None
    row = None
    payload_format = None
    try:
        metadata, row, payload_format = normalize_webhook_payload(payload)
        validation_error = None
        validation_stage = None
    except ValueError as exc:
        validation_error = exc
        error_text = str(exc).lower()
        if "metadata" in error_text:
            validation_stage = "validate_metadata_object"
        elif "row" in error_text:
            validation_stage = "validate_row_object"
        elif "rows" in error_text or "exactly one" in error_text:
            validation_stage = "validate_legacy_rows"
        else:
            validation_stage = "validate_payload_object"

    if validation_error is not None:
        record_api_failure(request, validation_error, validation_stage, 422, request_id)
        try:
            received_ist = current_ist()
            update_daily_request_counters(
                received_ist.date().isoformat(),
                received_ist.astimezone(timezone.utc),
                received_ist,
                {"request_count": 1, "valid_json_count": 1, "invalid_row_count": 1},
            )
        except Exception as exc:
            record_api_failure(request, exc, "persist_invalid_row_counters", 503, request_id)
            log_safe_error(logger, "Invalid row counter persistence", exc, __file__)
            raise HTTPException(status_code=503, detail="Webhook storage unavailable") from None
        logger.warning("Webhook rejected request_id=%s stage=%s", request_id, validation_stage)
        raise HTTPException(status_code=422, detail=str(validation_error))

    # Search is deliberately best-effort: a lookup failure must never discard
    # an otherwise valid TradingView webhook.
    row["instrument_search"] = search_instrument_for_webhook(row, metadata)

    try:
        saved = save_webhook_request(
            request=request,
            metadata=metadata,
            row=row,
            payload_format=payload_format,
            request_id=request_id,
        )
    except Exception as exc:
        record_api_failure(request, exc, "persist_webhook", 503, request_id)
        log_safe_error(logger, "TradingView webhook persistence", exc, __file__)
        logger.error("Webhook persistence failed request_id=%s", request_id)
        raise HTTPException(
            status_code=503,
            detail="Webhook storage unavailable; request was not confirmed",
        ) from None

    return {
        "status": "success",
        "message": "Webhook appended to daily document",
        **saved,
    }


@app.get("/health")
def health(request: Request):
    logger.info("Health check requested")
    try:
        db().command("ping")
        return {
            "status": "healthy",
            "mongodb": "connected",
            "database": settings.MONGO_DB_NAME,
            "collection": settings.MONGO_WEBHOOK_COLLECTION,
            "raw_payload_storage": settings.SAVE_RAW_WEBHOOK_DATA,
        }
    except Exception as exc:
        record_api_failure(request, exc, "health_check", 503)
        log_safe_error(logger, "Health check", exc, __file__)
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from None


@app.get("/", response_class=HTMLResponse)
def dashboard(
    request: Request,
    date: str | None = Query(default=None),
):
    collection = daily_webhook_collection()
    today = current_ist().date().isoformat()

    # Default to today's daily document when it exists. If it does not,
    # fall back to the latest date that actually contains saved webhook rows.
    if date:
        selected_date = date
    elif collection.find_one({"_id": today}, {"_id": 1}) is not None:
        selected_date = today
    else:
        latest_nonempty = collection.find_one(
            {"raw_requests.0": {"$exists": True}},
            sort=[("received_date", DESCENDING)],
            projection={"_id": 1},
        )
        selected_date = (
            latest_nonempty.get("_id")
            if latest_nonempty
            else today
        )

    try:
        datetime.strptime(selected_date, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format") from None

    daily_document = collection.find_one({"_id": selected_date}) or {}
    webhook_requests = daily_document.get("raw_requests", [])
    webhook_requests = sorted(
        webhook_requests,
        key=lambda item: item.get("received_at") or datetime.min.replace(tzinfo=timezone.utc),
        reverse=True,
    )

    # Jinja's tojson filter cannot serialize BSON/Python datetime values.
    # Prepare a JSON-safe display string while leaving the MongoDB record untouched.
    dashboard_requests = []
    for stored_item in webhook_requests:
        display_item = dict(stored_item)
        try:
            display_item["dashboard_json"] = json.dumps(
                stored_item,
                ensure_ascii=False,
                indent=2,
                default=str,
            )
        except (TypeError, ValueError) as exc:
            log_safe_error(logger, "Dashboard record JSON formatting", exc, __file__)
            display_item["dashboard_json"] = (
                "{\\n  \"error\": \"Unable to format stored record for display\"\\n}"
            )
        dashboard_requests.append(display_item)
    p1_column = next(
        (
            key
            for item in webhook_requests
            for key in item
            if key.startswith("p1_1_25_") and key.endswith("_adv")
        ),
        None,
    )
    p1_column_label = (
        f"P1 (1-25) {p1_column[len('p1_1_25_'):-len('_adv')]} [ADV]"
        if p1_column
        else "P1 (1-25) [ADV]"
    )
    raw_storage_enabled = daily_document.get(
        "raw_payload_storage_enabled",
        settings.SAVE_RAW_WEBHOOK_DATA,
    )

    logger.info(
        "Daily webhook dashboard viewed date=%s request_count=%s raw_saved=%s",
        selected_date,
        daily_document.get("request_count", 0),
        raw_storage_enabled,
    )

    return templates.TemplateResponse(
        request=request,
        name="dashboard.html",
        context={
            "active": "dashboard",
            "p1_column": p1_column,
            "p1_column_label": p1_column_label,
            "selected_date": selected_date,
            "webhooks": dashboard_requests,
            "webhook_count": daily_document.get("request_count", 0),
            "total_rows": daily_document.get("total_rows_received", 0),
            "valid_json_count": daily_document.get("valid_json_count", 0),
            "invalid_json_count": daily_document.get("invalid_json_count", 0),
            "raw_storage_enabled": raw_storage_enabled,
            "daily_document_id": daily_document.get("_id"),
            "mongo_database": settings.MONGO_DB_NAME,
            "webhook_collection_name": settings.MONGO_WEBHOOK_COLLECTION,
            "api_errors_collection_name": settings.MONGO_API_ERRORS_COLLECTION,
        },
    )
