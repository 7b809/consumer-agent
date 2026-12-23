import base64
import hmac
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pymongo import MongoClient, ReturnDocument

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


def collections():
    database = db()
    return (
        database["webhook_events"],
        database["eod_analysis"],
        database["unprocessed_webhooks"],
    )


def current_trading_date():
    return datetime.now(IST).date().isoformat()


def trading_date(payload):
    meta = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
    value = meta.get("date") or str(meta.get("datetime_ist", "")).split(" ")[0]
    return (
        datetime.strptime(str(value)[:10], "%Y-%m-%d").date().isoformat()
        if value
        else current_trading_date()
    )


def webhook_type(payload):
    return str(
        payload.get("webhook_type")
        or ("exit_webhook" if payload.get("exit") else "unknown")
    ).lower()


def tag_id(payload):
    return payload.get("tag_id") or payload.get("tagid") or payload.get("tagId")


def persist(payload):
    if not isinstance(payload, dict):
        raise ValueError("JSON object required")

    event_type = webhook_type(payload)
    day = trading_date(payload)
    tag = tag_id(payload)
    now = datetime.now(timezone.utc)
    raw = payload
    daily, eod, _ = collections()

    if event_type == "eod_table_summary":
        eod.find_one_and_update(
            {"_id": day},
            {
                "$setOnInsert": {"created_at": now},
                "$set": {
                    "date": day,
                    "last_updated_at": now,
                    "webhook_type": event_type,
                    "payload": raw,
                    "rows": raw.get("rows", []),
                    "total_rows": (raw.get("meta") or {}).get(
                        "total_rows", len(raw.get("rows", []))
                    ),
                    "eligible_rows": (raw.get("meta") or {}).get("eligible_rows"),
                    "targets_met": (raw.get("meta") or {}).get("targets_met"),
                },
            },
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        logger.info(
            "EOD summary stored date=%s rows=%s",
            day,
            len(raw.get("rows", [])),
        )
        return {
            "date": day,
            "collection": "eod_analysis",
            "event_type": event_type,
            "rows": len(raw.get("rows", [])),
        }

    event = {
        "created_at": now,
        "last_updated_at": now,
        "received_at": now,
        "webhook_type": event_type,
        "tag_id": tag,
        "signal_event": payload.get("signal_event") or payload.get("eventid"),
        "payload": raw,
    }
    daily.update_one(
        {"_id": day},
        {
            "$setOnInsert": {"date": day, "created_at": now},
            "$set": {"last_updated_at": now},
            "$push": {"events": event},
        },
        upsert=True,
    )

    if tag:
        signal_filter = {"_id": day, "signals.tag_id": tag}
        if event_type == "supertrend_webhook":
            found = daily.find_one(signal_filter, {"_id": 1})
            if found:
                daily.update_one(
                    signal_filter,
                    {
                        "$set": {
                            "signals.$.supertrend": raw,
                            "signals.$.last_event_type": event_type,
                            "signals.$.last_updated_at": now,
                        }
                    },
                )
            else:
                daily.update_one(
                    {"_id": day},
                    {
                        "$push": {
                            "signals": {
                                "tag_id": tag,
                                "signal_event": payload.get("signal_event"),
                                "created_at": now,
                                "last_updated_at": now,
                                "supertrend": raw,
                                "last_event_type": event_type,
                            }
                        }
                    },
                )
        else:
            fields = {
                "signals.$.last_payload": raw,
                "signals.$.last_event_type": event_type,
                "signals.$.last_updated_at": now,
            }
            if event_type == "xm_levels_webhook":
                fields["signals.$.xm_levels"] = raw
            if payload.get("exit") is True or event_type == "exit_webhook":
                fields["signals.$.exit"] = raw

            result = daily.update_one(signal_filter, {"$set": fields})
            if result.matched_count == 0:
                orphan = {
                    "tag_id": tag,
                    "created_at": now,
                    "last_updated_at": now,
                    "last_event_type": event_type,
                    "last_payload": raw,
                    "orphan": True,
                }
                if event_type == "xm_levels_webhook":
                    orphan["xm_levels"] = raw
                if payload.get("exit") is True or event_type == "exit_webhook":
                    orphan["exit"] = raw
                daily.update_one({"_id": day}, {"$push": {"signals": orphan}})

    logger.info(
        "Webhook processed collection=webhook_events type=%s date=%s tag=%s",
        event_type,
        day,
        tag or "-",
    )
    return {
        "date": day,
        "collection": "webhook_events",
        "event_type": event_type,
        "tag_id": tag,
        "stored": True,
    }


def save_unprocessed_request(
    *,
    raw_body,
    payload,
    request,
    failure_code,
    failure_stage,
    exception=None,
):
    """Append a failed authenticated request to one daily fallback document."""
    supplied_date = None
    if isinstance(payload, dict):
        meta = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
        supplied_date = meta.get("date") or str(meta.get("datetime_ist", "")).split(" ")[0]

    try:
        day = trading_date(payload) if isinstance(payload, dict) else current_trading_date()
    except (TypeError, ValueError, OverflowError):
        day = current_trading_date()

    now = datetime.now(timezone.utc)
    request_id = str(uuid4())
    try:
        raw_text = raw_body.decode("utf-8")
    except UnicodeDecodeError:
        raw_text = None

    record = {
        "request_id": request_id,
        "received_at": now,
        "method": request.method,
        "path": request.url.path,
        "content_type": request.headers.get("content-type"),
        "payload": payload if isinstance(payload, (dict, list)) else None,
        "raw_body": raw_text,
        "raw_body_base64": base64.b64encode(raw_body).decode("ascii"),
        "failure_code": failure_code,
        "failure_stage": failure_stage,
        "exception_type": type(exception).__name__ if exception else None,
        "supplied_trading_date": str(supplied_date) if supplied_date else None,
    }

    _, _, fallback = collections()
    fallback.update_one(
        {"_id": day},
        {
            "$setOnInsert": {"date": day, "created_at": now},
            "$set": {"last_updated_at": now},
            "$push": {"requests": record},
        },
        upsert=True,
    )
    logger.warning(
        "Unprocessed request preserved collection=unprocessed_webhooks date=%s request_id=%s code=%s stage=%s",
        day,
        request_id,
        failure_code,
        failure_stage,
    )
    return {"date": day, "request_id": request_id, "collection": "unprocessed_webhooks"}


@asynccontextmanager
async def lifespan(app):
    logger.info("Agent C1 startup initiated")
    try:
        db()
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
    title="Agent C1 Webhook Collector",
    version="1.1.0",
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


def days():
    daily, eod, fallback = collections()
    all_days = (
        daily.distinct("_id")
        + eod.distinct("_id")
        + fallback.distinct("_id")
    )
    return sorted(set(all_days), reverse=True)


@app.post("/webhook/tradingview")
async def receive(
    request: Request,
    x_webhook_secret: str | None = Header(default=None),
):
    request_id = str(uuid4())
    logger.info("Webhook request received request_id=%s path=%s", request_id, request.url.path)

    try:
        raw_body = await request.body()
    except Exception as exc:
        log_safe_error(logger, "Webhook body read", exc, __file__)
        raise HTTPException(status_code=400, detail="Unable to read request body") from None

    if settings.WEBHOOK_SECRET and not hmac.compare_digest(
        settings.WEBHOOK_SECRET, x_webhook_secret or ""
    ):
        logger.warning("Webhook authentication rejected request_id=%s", request_id)
        raise HTTPException(status_code=401, detail="Invalid webhook secret")

    try:
        payload = json.loads(raw_body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        try:
            saved = save_unprocessed_request(
                raw_body=raw_body,
                payload=None,
                request=request,
                failure_code="invalid_json",
                failure_stage="request_parsing",
                exception=exc,
            )
        except Exception as fallback_exc:
            log_safe_error(logger, "Fallback persistence after invalid JSON", fallback_exc, __file__)
            raise HTTPException(
                status_code=503,
                detail="Invalid request; fallback storage unavailable",
            ) from None
        logger.warning(
            "Webhook rejected and preserved request_id=%s fallback_id=%s",
            request_id,
            saved["request_id"],
        )
        raise HTTPException(status_code=400, detail="Invalid JSON; request preserved")

    if not isinstance(payload, dict):
        try:
            saved = save_unprocessed_request(
                raw_body=raw_body,
                payload=payload,
                request=request,
                failure_code="invalid_payload_type",
                failure_stage="request_validation",
            )
        except Exception as exc:
            log_safe_error(logger, "Fallback persistence for invalid payload", exc, __file__)
            raise HTTPException(
                status_code=503,
                detail="Invalid request; fallback storage unavailable",
            ) from None
        logger.warning(
            "Webhook rejected and preserved request_id=%s fallback_id=%s",
            request_id,
            saved["request_id"],
        )
        raise HTTPException(status_code=400, detail="JSON body must be an object; request preserved")

    try:
        result = persist(payload)
        logger.info(
            "Webhook request completed request_id=%s type=%s date=%s",
            request_id,
            result.get("event_type"),
            result.get("date"),
        )
        return {"status": "success", **result}
    except (ValueError, TypeError) as exc:
        try:
            saved = save_unprocessed_request(
                raw_body=raw_body,
                payload=payload,
                request=request,
                failure_code="payload_processing_failed",
                failure_stage="payload_validation",
                exception=exc,
            )
        except Exception as fallback_exc:
            log_safe_error(logger, "Fallback persistence after validation failure", fallback_exc, __file__)
            raise HTTPException(
                status_code=503,
                detail="Request processing failed; fallback storage unavailable",
            ) from None
        logger.warning(
            "Webhook processing failed and request preserved request_id=%s fallback_id=%s",
            request_id,
            saved["request_id"],
        )
        raise HTTPException(
            status_code=400,
            detail="Request processing failed; original request preserved",
        ) from None
    except Exception as exc:
        log_safe_error(logger, "Webhook processing", exc, __file__)
        try:
            saved = save_unprocessed_request(
                raw_body=raw_body,
                payload=payload,
                request=request,
                failure_code="processing_failed",
                failure_stage="database_or_processing",
                exception=exc,
            )
        except Exception as fallback_exc:
            log_safe_error(logger, "Fallback persistence after processing failure", fallback_exc, __file__)
            raise HTTPException(
                status_code=503,
                detail="Request processing failed; fallback storage unavailable",
            ) from None
        logger.warning(
            "Webhook processing failed and request preserved request_id=%s fallback_id=%s",
            request_id,
            saved["request_id"],
        )
        raise HTTPException(
            status_code=500,
            detail="Request processing failed; original request preserved",
        ) from None


@app.get("/health")
def health():
    logger.info("Health check requested")
    try:
        db().command("ping")
        logger.info("Health check successful")
        return {
            "status": "healthy",
            "mongodb": "connected",
            "database": settings.MONGO_DB_NAME,
        }
    except Exception as exc:
        log_safe_error(logger, "Health check", exc, __file__)
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from None


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request, date: str | None = Query(default=None)):
    daily, eod, _ = collections()
    available_dates = days()
    selected = date or (
        available_dates[0] if available_dates else current_trading_date()
    )
    daily_doc = daily.find_one({"_id": selected}) or {}
    eod_doc = eod.find_one({"_id": selected}) or {}
    logger.info("Dashboard viewed date=%s", selected)
    return templates.TemplateResponse(
        request=request,
        name="dashboard.html",
        context={
            "active": "dashboard",
            "dates": available_dates,
            "selected_date": selected,
            "signal_count": len(daily_doc.get("signals", [])),
            "event_count": len(daily_doc.get("events", [])),
            "eod_rows": len(eod_doc.get("rows", [])),
            "recent_events": list(reversed(daily_doc.get("events", [])[-15:])),
        },
    )


@app.get("/events", response_class=HTMLResponse)
def event_page(request: Request, date: str | None = None):
    daily, _, _ = collections()
    available_dates = days()
    selected = date or (available_dates[0] if available_dates else "")
    daily_doc = daily.find_one({"_id": selected}) or {}
    logger.info("Event history viewed date=%s", selected)
    return templates.TemplateResponse(
        request=request,
        name="events.html",
        context={
            "active": "events",
            "dates": available_dates,
            "selected_date": selected,
            "events": list(reversed(daily_doc.get("events", []))),
        },
    )


@app.get("/analysis", response_class=HTMLResponse)
def analysis_page(request: Request, date: str | None = None):
    _, eod, _ = collections()
    available_dates = days()
    selected = date or (available_dates[0] if available_dates else "")
    analysis = eod.find_one({"_id": selected}) or {}
    logger.info("EOD analysis viewed date=%s", selected)
    return templates.TemplateResponse(
        request=request,
        name="analysis.html",
        context={
            "active": "analysis",
            "dates": available_dates,
            "selected_date": selected,
            "analysis": analysis,
            "rows": analysis.get("rows", []),
        },
    )


@app.get("/api/days")
def api_days():
    logger.info("Trading dates API requested")
    return {"dates": days()}


@app.get("/api/day/{date}")
def api_day(date: str):
    daily, eod, fallback = collections()
    logger.info("Daily data API requested date=%s", date)
    return {
        "date": date,
        "webhook_events": daily.find_one({"_id": date}, {"_id": 0}) or {},
        "eod_analysis": eod.find_one({"_id": date}, {"_id": 0}) or {},
        "unprocessed_webhooks": fallback.find_one({"_id": date}, {"_id": 0}) or {},
    }


@app.get("/api/unprocessed/{date}")
def api_unprocessed(date: str):
    _, _, fallback = collections()
    logger.info("Unprocessed webhook API requested date=%s", date)
    return fallback.find_one({"_id": date}, {"_id": 0}) or {
        "date": date,
        "requests": [],
    }
