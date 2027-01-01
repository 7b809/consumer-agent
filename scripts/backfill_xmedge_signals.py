"""Backfill independent XM-TradeEdgePro signals into existing daily webhook documents.

Usage:
    python -m scripts.backfill_xmedge_signals --dry-run
    python -m scripts.backfill_xmedge_signals --apply
    python -m scripts.backfill_xmedge_signals --apply --retry-errors
    python -m scripts.backfill_xmedge_signals --apply --start-date 2026-12-30 --end-date 2026-12-31

The script updates existing raw_requests and instrument_searches array entries in place.
It never appends or duplicates records and does not touch TradingView xm_signal or
Sandbox order fields.
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

# Support both "python -m scripts.backfill_xmedge_signals" and direct execution.
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.config import settings
from main import build_market_analysis, calculate_xmedge_with_retries, daily_webhook_collection

logger = logging.getLogger("backfill_xmedge_signals")


def _has_signal(value: Any) -> bool:
    return isinstance(value, dict) and bool(value)


def _already_processed(value: Any, retry_errors: bool) -> bool:
    if not _has_signal(value):
        return False
    if retry_errors and value.get("status") in {"error", "failed"}:
        return False
    return True


def _record_metadata(document: dict, raw: dict, search: dict) -> dict:
    date_value = (
        raw.get("date")
        or raw.get("session_ymd")
        or search.get("date")
        or document.get("trading_date")
        or document.get("received_date")
        or document.get("_id")
    )
    return {
        "date": date_value,
        "session_ymd": raw.get("session_ymd") or search.get("session_ymd"),
        "symbol": raw.get("symbol") or search.get("symbol"),
        "timeframe": raw.get("timeframe"),
    }


def _merge_record(raw: dict, search: dict) -> dict:
    # Search record contains the resolved Upstox instrument key. Keep all raw
    # TradingView fields (including xm_signal) while enriching with search fields.
    merged = dict(raw)
    merged.update({key: value for key, value in search.items() if value is not None})
    return merged


def _persist_signal(collection, document_id, request_id, signal, has_raw, has_search):
    set_fields = {}
    if has_raw:
        set_fields["raw_requests.$[raw].xmedge_signal"] = signal
    if has_search:
        set_fields["instrument_searches.$[search].xmedge_signal"] = signal

    filters = []
    if has_raw:
        filters.append({"raw.request_id": request_id})
    if has_search:
        filters.append({"search.request_id": request_id})

    result = collection.update_one(
        {"_id": document_id},
        {"$set": set_fields},
        array_filters=filters,
    )
    return result.modified_count > 0


def _persist_market_analysis(collection, document_id, request_id, analysis, has_raw, has_search):
    """Idempotently update the existing webhook entries without appending records."""
    fields = {}
    filters = []
    if has_raw:
        fields["raw_requests.$[raw].market_analysis"] = analysis
        filters.append({"raw.request_id": request_id})
    if has_search:
        fields["instrument_searches.$[search].market_analysis"] = analysis
        filters.append({"search.request_id": request_id})
    if not fields:
        return False
    result = collection.update_one(
        {"_id": document_id},
        {"$set": fields},
        array_filters=filters,
    )
    return result.modified_count > 0


def _build_date_query(start_date: str | None, end_date: str | None) -> dict:
    """Build an inclusive filter for ISO YYYY-MM-DD daily document dates."""
    if start_date:
        datetime.strptime(start_date, "%Y-%m-%d")
    if end_date:
        datetime.strptime(end_date, "%Y-%m-%d")
    if start_date and end_date and start_date > end_date:
        raise ValueError("--start-date must be on or before --end-date")

    bounds = {}
    if start_date:
        bounds["$gte"] = start_date
    if end_date:
        bounds["$lte"] = end_date
    if not bounds:
        return {}

    # Daily documents use ISO date strings. Check all known date fields so the
    # filter remains compatible with documents whose _id/date metadata differs.
    return {"$or": [{field: bounds} for field in ("_id", "received_date", "trading_date")]}


def run_backfill(
    dry_run: bool = True,
    retry_errors: bool = False,
    limit: int | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict:
    collection = daily_webhook_collection()
    totals = {
        "documents": 0,
        "records_seen": 0,
        "calculated": 0,
        "would_calculate": 0,
        "skipped_existing": 0,
        "skipped_missing_instrument": 0,
        "failed": 0,
        "updated": 0,\n        "market_analysis_calculated": 0,
    }

    date_query = _build_date_query(start_date, end_date)
    cursor = collection.find(
        date_query,
        {
            "_id": 1,
            "received_date": 1,
            "trading_date": 1,
            "raw_requests": 1,
            "instrument_searches": 1,
        },
    ).sort("_id", 1)

    for document in cursor:
        if limit is not None and totals["documents"] >= limit:
            break
        totals["documents"] += 1
        document_id = document.get("_id")
        raw_items = document.get("raw_requests") or []
        search_items = document.get("instrument_searches") or []

        raw_by_id = {
            item.get("request_id"): item
            for item in raw_items
            if isinstance(item, dict) and item.get("request_id")
        }
        search_by_id = {
            item.get("request_id"): item
            for item in search_items
            if isinstance(item, dict) and item.get("request_id")
        }

        # Iterate the union so legacy records existing in only one array can
        # still be considered without creating or appending any new array entry.
        request_ids = list(dict.fromkeys([*raw_by_id.keys(), *search_by_id.keys()]))
        for request_id in request_ids:
            raw = raw_by_id.get(request_id, {})
            search = search_by_id.get(request_id, {})
            totals["records_seen"] += 1

            current_signal = raw.get("xmedge_signal") or search.get("xmedge_signal")
            existing_analysis = raw.get("market_analysis") or search.get("market_analysis")
            signal_done = _already_processed(current_signal, retry_errors)
            analysis_done = isinstance(existing_analysis, dict) and existing_analysis.get("status") == "success"
            if signal_done and analysis_done:
                totals["skipped_existing"] += 1
                continue

            row = _merge_record(raw, search)
            instrument_key = row.get("instrument_key")
            if not instrument_key:
                totals["skipped_missing_instrument"] += 1
                continue

            metadata = _record_metadata(document, raw, search)
            if not row.get("st_time"):
                row["st_time"] = search.get("st_time") or raw.get("st_time")

            if dry_run:
                totals["would_calculate"] += 1
                continue

            try:
                has_raw = request_id in raw_by_id
                has_search = request_id in search_by_id
                updated = False
                if not signal_done:
                    signal = calculate_xmedge_with_retries(
                        row=row, metadata=metadata, request_id=str(request_id), max_attempts=3,
                    )
                    if not isinstance(signal, dict):
                        signal = {"status": "error", "error_type": "invalid_calculation_result", "instrument_key": instrument_key}
                    updated = _persist_signal(collection, document_id, request_id, signal, has_raw, has_search) or updated
                    totals["calculated"] += 1
                    if signal.get("status") == "error":
                        totals["failed"] += 1
                if not analysis_done:
                    analysis = build_market_analysis(row, metadata, str(request_id), historical=True)
                    updated = _persist_market_analysis(collection, document_id, request_id, analysis, has_raw, has_search) or updated
                    totals["market_analysis_calculated"] = totals.get("market_analysis_calculated", 0) + 1
                    if analysis.get("status") != "success":
                        totals["failed"] += 1
                if updated:
                    totals["updated"] += 1
                signal_result = signal if not signal_done else current_signal
                logger.info(
                    "Backfill record document=%s request_id=%s signal_status=%s signal=%s market_analysis_status=%s",
                    document_id,
                    request_id,
                    signal_result.get("status") if isinstance(signal_result, dict) else "not_calculated",
                    (signal_result.get("signal_type") or "NONE") if isinstance(signal_result, dict) else "NONE",
                    analysis.get("status") if "analysis" in locals() and isinstance(analysis, dict) else "already_processed",
                )
            except Exception:
                totals["failed"] += 1
                logger.exception(
                    "Backfill failed document=%s request_id=%s",
                    document_id,
                    request_id,
                )

    return totals


def main() -> int:
    parser = argparse.ArgumentParser(description="Backfill XM-TradeEdgePro signals in daily MongoDB webhook documents.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Count eligible records without calculating or writing (default).")
    mode.add_argument("--apply", action="store_true", help="Run calculations and update existing records in MongoDB.")
    parser.add_argument("--retry-errors", action="store_true", help="Recalculate records whose existing xmedge_signal status is error/failed.")
    parser.add_argument("--limit", type=int, default=None, help="Optional maximum number of daily documents to scan.")
    parser.add_argument("--start-date", type=str, default=None, help="Inclusive first daily document date (YYYY-MM-DD).")
    parser.add_argument("--end-date", type=str, default=None, help="Inclusive last daily document date (YYYY-MM-DD).")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    dry_run = not args.apply
    try:
        _build_date_query(args.start_date, args.end_date)
    except ValueError as exc:
        parser.error(str(exc) if "time data" not in str(exc) else "Dates must use YYYY-MM-DD format.")
    logger.info(
        "Starting XM Edge + market analysis backfill mode=%s database=%s collection=%s retry_errors=%s date_range=%s..%s",
        "dry-run" if dry_run else "apply",
        settings.MONGO_DB_NAME,
        settings.MONGO_WEBHOOK_COLLECTION,
        args.retry_errors,
        args.start_date or "MIN",
        args.end_date or "MAX",
    )
    started = time.monotonic()
    totals = run_backfill(
        dry_run=dry_run,
        retry_errors=args.retry_errors,
        limit=args.limit,
        start_date=args.start_date,
        end_date=args.end_date,
    )
    totals["elapsed_seconds"] = round(time.monotonic() - started, 2)
    logger.info("XM Edge + market analysis backfill summary: %s", totals)
    print(totals)
    return 1 if totals["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
