#!/usr/bin/env python3
"""Backfill flattened option instrument fields, matching historical 1m OHLC and S1.

Dry-run by default. --apply writes only root-level enrichment fields on each
raw_requests item, removes its legacy nested instrument_search object, and
preserves all other webhook/document fields.
"""
import argparse
import time

from main import (
    daily_webhook_collection,
    fetch_candle_data_for_record,
    flatten_legacy_instrument_search,
)
from core.logger import get_logger, log_safe_error

logger = get_logger(__file__)

INSTRUMENT_FIELDS = (
    "status", "query", "underlying_symbol", "instrument_key", "trading_symbol",
    "name", "exchange", "expiry", "instrument_type", "strike_price",
    "lot_size", "underlying_key", "instrument_error_code",
)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Write changes; default is dry-run.")
    parser.add_argument("--date", help="Limit to one daily document (YYYY-MM-DD).")
    parser.add_argument("--retry-failed", action="store_true",
                        help="Retry records with candle_status error or not_found.")
    parser.add_argument("--delay", type=float, default=0.15,
                        help="Delay between historical API calls (default: 0.15 seconds).")
    return parser.parse_args()


def main():
    args = parse_args()
    collection = daily_webhook_collection()
    query = {"raw_requests.0": {"$exists": True}}
    if args.date:
        query["_id"] = args.date

    totals = {
        "documents": 0, "records_seen": 0, "already_complete": 0,
        "missing_instrument": 0, "would_process": 0, "updated": 0,
        "candle_not_found": 0, "candle_errors": 0, "write_failures": 0,
    }

    for document in collection.find(query).sort("_id", 1):
        totals["documents"] += 1
        document_id = document.get("_id")
        for index, original in enumerate(document.get("raw_requests", [])):
            totals["records_seen"] += 1
            if not isinstance(original, dict):
                continue

            legacy_fields = flatten_legacy_instrument_search(original)
            record = dict(original)
            record.update(legacy_fields)

            candle_status = record.get("candle_status")
            has_legacy_wrapper = isinstance(original.get("instrument_search"), dict)
            if candle_status == "success" and not has_legacy_wrapper:
                totals["already_complete"] += 1
                continue
            if candle_status in {"error", "not_found"} and not args.retry_failed and not has_legacy_wrapper:
                totals["already_complete"] += 1
                continue

            if not record.get("instrument_key"):
                totals["missing_instrument"] += 1
                logger.warning("Historical candle skipped document=%s index=%s reason=instrument_key_missing",
                               document_id, index)
                continue

            totals["would_process"] += 1
            if not args.apply:
                continue

            try:
                candle_result = fetch_candle_data_for_record(record, historical=True)
                fields_to_set = {
                    key: record[key] for key in INSTRUMENT_FIELDS if key in record
                }
                fields_to_set.update(candle_result)
                update = {
                    "$set": {
                        f"raw_requests.{index}.{key}": value
                        for key, value in fields_to_set.items()
                    }
                }
                if "instrument_search" in original:
                    update["$unset"] = {f"raw_requests.{index}.instrument_search": ""}
                result = collection.update_one({"_id": document_id}, update)
                if result.matched_count != 1:
                    totals["write_failures"] += 1
                    continue

                totals["updated"] += 1
                if candle_result.get("candle_status") == "not_found":
                    totals["candle_not_found"] += 1
                elif candle_result.get("candle_status") == "error":
                    totals["candle_errors"] += 1

                logger.info("Historical candle backfill document=%s index=%s status=%s",
                            document_id, index, candle_result.get("candle_status"))
                if args.delay > 0:
                    time.sleep(args.delay)
            except Exception as exc:
                totals["write_failures"] += 1
                log_safe_error(logger, "Historical candle backfill", exc, __file__)
                logger.error("Historical candle backfill failed document=%s index=%s",
                             document_id, index)

    logger.info("Historical candle backfill summary apply=%s totals=%s", args.apply, totals)
    print("HISTORICAL CANDLE BACKFILL COMPLETE" if args.apply else "DRY RUN — no database changes made.")
    for key, value in totals.items():
        print(f"{key}: {value}")
    if not args.apply:
        print("Run with --apply to fetch historical candles and update MongoDB.")


if __name__ == "__main__":
    main()
