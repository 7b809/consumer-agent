import json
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
    return db()["tradingview_webhook_daily"]


def daily_api_error_collection():
    return db()["api_processing_errors_daily"]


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


def payload_metadata(payload):
    """Extract display metadata only; never alter the received payload."""
    if not isinstance(payload, dict):
        return {}

    rows = payload.get("rows")
    return {
        "source": payload.get("source"),
        "symbol": payload.get("symbol"),
        "timeframe": payload.get("timeframe"),
        "session_ymd": payload.get("session_ymd"),
        "row_count": payload.get("row_count"),
        "rows_received": len(rows) if isinstance(rows, list) else None,
    }


def save_webhook_request(
    request,
    raw_body,
    payload=None,
    parse_error=None,
    request_id=None,
):
    """Atomically append one webhook request to its received-date document."""
    received_ist = current_ist()
    received_utc = received_ist.astimezone(timezone.utc)
    received_date = received_ist.date().isoformat()
    request_id = request_id or str(uuid4())
    parse_status = "invalid_json" if parse_error else "valid_json"
    metadata = payload_metadata(payload)

    request_entry = {
        "request_id": request_id,
        "received_at": received_utc,
        "received_at_ist": received_ist.isoformat(),
        "http_method": request.method,
        "request_path": request.url.path,
        "content_type": request.headers.get("content-type"),
        "parse_status": parse_status,
        "payload_metadata": metadata,
    }

    if settings.SAVE_RAW_WEBHOOK_DATA:
        # Store the parsed payload only; never persist the raw HTTP body.
        if not parse_error:
            request_entry["payload"] = payload
        else:
            request_entry["parse_error_type"] = type(parse_error).__name__

    collection = daily_webhook_collection()
    update = {
        # Do not initialize counter fields here: they are incremented below.
        # A field cannot appear in both $setOnInsert and $inc in one update.
        "$setOnInsert": {
            "received_date": received_date,
            "created_at": received_utc,
        },
        "$set": {
            "last_received_at": received_utc,
            "last_received_at_ist": received_ist.isoformat(),
            "raw_payload_storage_enabled": settings.SAVE_RAW_WEBHOOK_DATA,
        },
        "$inc": {
            "request_count": 1,
            "valid_json_count": 1 if not parse_error else 0,
            "invalid_json_count": 1 if parse_error else 0,
            "total_rows_received": metadata.get("rows_received") or 0,
        },
    }
    if settings.SAVE_RAW_WEBHOOK_DATA:
        update["$push"] = {"raw_requests": request_entry}

    # One document per IST date; $push and $inc are atomic for concurrent requests.
    collection.update_one(
        {"_id": received_date},
        update,
        upsert=True,
    )

    logger.info(
        "Webhook appended request_id=%s date=%s parse_status=%s raw_saved=%s",
        request_id,
        received_date,
        parse_status,
        settings.SAVE_RAW_WEBHOOK_DATA,
    )
    return {
        "request_id": request_id,
        "document_id": received_date,
        "received_date": received_date,
        "parse_status": parse_status,
        "request_count_incremented": True,
        "raw_payload_saved": settings.SAVE_RAW_WEBHOOK_DATA,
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
    version="3.0.1",
    lifespan=lifespan,
)


@app.middleware("http")
async def safe_exception_middleware(request: Request, call_next):
    try:
        response = await call_next(request)
        if response.status_code >= 500 and not getattr(request.state, "api_failure_recorded", False):
            record_api_failure(request, RuntimeError("API returned server error"),
                               "unhandled_server_response", response.status_code)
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
        raw_body = await request.body()
    except Exception as exc:
        record_api_failure(request, exc, "read_request_body", 400, request_id)
        log_safe_error(logger, "TradingView request body read", exc, __file__)
        raise HTTPException(
            status_code=400,
            detail="Unable to read request body",
        ) from None

    try:
        payload = json.loads(raw_body)
    except (json.JSONDecodeError, UnicodeDecodeError) as parse_exc:
        record_api_failure(request, parse_exc, "parse_request_json", 400, request_id)
        try:
            saved = save_webhook_request(
                request=request,
                raw_body=raw_body,
                parse_error=parse_exc,
                request_id=request_id,
            )
        except Exception as exc:
            record_api_failure(request, exc, "persist_invalid_webhook", 503, request_id)
            log_safe_error(logger, "Invalid webhook request persistence", exc, __file__)
            raise HTTPException(
                status_code=503,
                detail="Webhook storage unavailable",
            ) from None

        logger.warning(
            "Invalid JSON webhook appended request_id=%s",
            saved["request_id"],
        )
        raise HTTPException(
            status_code=400,
            detail="Invalid JSON; request was preserved when raw storage is enabled",
        ) from None

    try:
        saved = save_webhook_request(
            request=request,
            raw_body=raw_body,
            payload=payload,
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
def health():
    logger.info("Health check requested")
    try:
        db().command("ping")
        return {
            "status": "healthy",
            "mongodb": "connected",
            "database": settings.MONGO_DB_NAME,
            "collection": "tradingview_webhook_daily",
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
    available_dates = sorted(
        collection.distinct("received_date"),
        reverse=True,
    )
    selected_date = date or (
        available_dates[0] if available_dates else current_ist().date().isoformat()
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
            "dates": available_dates,
            "selected_date": selected_date,
            "webhooks": webhook_requests,
            "webhook_count": daily_document.get("request_count", 0),
            "total_rows": daily_document.get("total_rows_received", 0),
            "valid_json_count": daily_document.get("valid_json_count", 0),
            "invalid_json_count": daily_document.get("invalid_json_count", 0),
            "raw_storage_enabled": raw_storage_enabled,
            "daily_document_id": daily_document.get("_id"),
        },
    )
