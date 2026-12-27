import base64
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


def webhook_collection():
    return db()["tradingview_webhooks"]


def connect_database():
    database = db()
    database["tradingview_webhooks"].create_index(
        [("received_date", DESCENDING), ("received_at", DESCENDING)],
        name="received_date_received_at",
    )
    logger.info("Webhook collection and dashboard index ready")


def current_ist():
    return datetime.now(IST)


def payload_metadata(payload):
    """Extract display metadata only; the original payload is stored unchanged."""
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


def save_webhook_request(request, raw_body, payload=None, parse_error=None, request_id=None):
    """Persist one complete HTTP request as one MongoDB document."""
    received_ist = current_ist()
    received_utc = received_ist.astimezone(timezone.utc)
    request_id = request_id or str(uuid4())

    document = {
        "request_id": request_id,
        "received_at": received_utc,
        "received_at_ist": received_ist.isoformat(),
        "received_date": received_ist.date().isoformat(),
        "http_method": request.method,
        "request_path": request.url.path,
        "content_type": request.headers.get("content-type"),
        "payload": payload,
        "payload_metadata": payload_metadata(payload),
        "parse_status": "invalid_json" if parse_error else "valid_json",
    }

    if parse_error:
        document["parse_error_type"] = type(parse_error).__name__
        document["raw_body"] = raw_body.decode("utf-8", errors="replace")
        document["raw_body_base64"] = base64.b64encode(raw_body).decode("ascii")

    result = webhook_collection().insert_one(document)
    logger.info(
        "Webhook payload stored request_id=%s mongo_id=%s date=%s parse_status=%s",
        request_id,
        str(result.inserted_id),
        document["received_date"],
        document["parse_status"],
    )
    return {
        "request_id": request_id,
        "document_id": str(result.inserted_id),
        "received_date": document["received_date"],
        "parse_status": document["parse_status"],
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
    version="2.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def safe_exception_middleware(request: Request, call_next):
    try:
        return await call_next(request)
    except Exception as exc:
        log_safe_error(logger, "Unhandled request error", exc, __file__)
        return JSONResponse(
            status_code=500,
            content={"detail": "Internal server error"},
        )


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
        log_safe_error(logger, "TradingView request body read", exc, __file__)
        raise HTTPException(
            status_code=400,
            detail="Unable to read request body",
        ) from None

    try:
        payload = json.loads(raw_body)
    except (json.JSONDecodeError, UnicodeDecodeError) as parse_exc:
        try:
            saved = save_webhook_request(
                request=request,
                raw_body=raw_body,
                parse_error=parse_exc,
                request_id=request_id,
            )
        except Exception as exc:
            log_safe_error(logger, "Invalid webhook request persistence", exc, __file__)
            raise HTTPException(
                status_code=503,
                detail="Webhook storage unavailable",
            ) from None

        logger.warning(
            "Invalid JSON webhook preserved request_id=%s",
            saved["request_id"],
        )
        raise HTTPException(
            status_code=400,
            detail="Invalid JSON; original request body was preserved",
        ) from None

    try:
        saved = save_webhook_request(
            request=request,
            raw_body=raw_body,
            payload=payload,
            request_id=request_id,
        )
    except Exception as exc:
        log_safe_error(logger, "TradingView webhook persistence", exc, __file__)
        logger.error("Webhook persistence failed request_id=%s", request_id)
        raise HTTPException(
            status_code=503,
            detail="Webhook storage unavailable; request was not confirmed",
        ) from None

    return {
        "status": "success",
        "message": "Webhook payload stored",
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
            "collection": "tradingview_webhooks",
        }
    except Exception as exc:
        log_safe_error(logger, "Health check", exc, __file__)
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from None


@app.get("/", response_class=HTMLResponse)
def dashboard(
    request: Request,
    date: str | None = Query(default=None),
):
    collection = webhook_collection()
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

    webhooks = list(
        collection.find({"received_date": selected_date}).sort("received_at", DESCENDING)
    )
    total_rows = sum(
        item.get("payload_metadata", {}).get("rows_received") or 0
        for item in webhooks
    )

    logger.info(
        "Webhook dashboard viewed date=%s webhook_count=%s",
        selected_date,
        len(webhooks),
    )

    return templates.TemplateResponse(
        request=request,
        name="dashboard.html",
        context={
            "active": "dashboard",
            "dates": available_dates,
            "selected_date": selected_date,
            "webhooks": webhooks,
            "webhook_count": len(webhooks),
            "total_rows": total_rows,
        },
    )
