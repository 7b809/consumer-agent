#!/usr/bin/env python3
"""Backfill instrument_search into existing daily webhook raw_requests.

Safe by default: performs a dry run. Pass --apply to call the search API and
write results. Existing records and unrelated document fields are preserved.
"""
import argparse
import time

from main import daily_webhook_collection, search_instrument_for_webhook
from core.logger import get_logger, log_safe_error

logger = get_logger(__file__)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Call API and write results (otherwise dry-run).")
    parser.add_argument("--date", help="Process one IST date (YYYY-MM-DD); default: all daily documents.")
    parser.add_argument("--retry-errors", action="store_true",
                        help="Also retry records whose existing instrument_search status is error.")
    parser.add_argument("--delay", type=float, default=0.15,
                        help="Seconds to wait between API calls (default: 0.15).")
    return parser.parse_args()


def backfill():
    args = parse_args()
    collection = daily_webhook_collection()
    query = {"raw_requests.0": {"$exists": True}}
    if args.date:
        query["_id"] = args.date

    totals = {"documents": 0, "records_seen": 0, "already_done": 0,
              "missing_fields": 0, "would_process": 0, "updated": 0,
              "not_found": 0, "errors": 0, "write_failures": 0}

    for document in collection.find(query).sort("_id", 1):
        totals["documents"] += 1
        document_id = document.get("_id")
        records = document.get("raw_requests", [])
        for index, record in enumerate(records):
            totals["records_seen"] += 1
            if not isinstance(record, dict):
                totals["missing_fields"] += 1
                continue

            existing = record.get("instrument_search")
            if isinstance(existing, dict):
                status = existing.get("status")
                if status != "error" or not args.retry_errors:
                    totals["already_done"] += 1
                    continue

            calc_strike = record.get("calc_strike")
            symbol = record.get("symbol")
            if not calc_strike or not symbol:
                totals["missing_fields"] += 1
                logger.warning("Backfill skipped document=%s array_index=%s reason=missing_symbol_or_calc_strike",
                               document_id, index)
                continue

            totals["would_process"] += 1
            if not args.apply:
                continue

            try:
                result = search_instrument_for_webhook(record, record)
                update_result = collection.update_one(
                    {"_id": document_id},
                    {"$set": {f"raw_requests.{index}.instrument_search": result}},
                )
                if update_result.matched_count != 1:
                    totals["write_failures"] += 1
                    logger.error("Backfill write missed document=%s array_index=%s", document_id, index)
                    continue

                totals["updated"] += 1
                if result.get("status") == "not_found":
                    totals["not_found"] += 1
                elif result.get("status") == "error":
                    totals["errors"] += 1

                logger.info("Backfill record processed document=%s array_index=%s status=%s",
                            document_id, index, result.get("status"))
                if args.delay > 0:
                    time.sleep(args.delay)
            except Exception as exc:
                totals["write_failures"] += 1
                log_safe_error(logger, "Historical instrument search backfill", exc, __file__)
                logger.error("Backfill failed document=%s array_index=%s", document_id, index)

    logger.info("Historical instrument search backfill summary apply=%s totals=%s", args.apply, totals)
    print("DRY RUN — no database changes made." if not args.apply else "BACKFILL COMPLETE")
    for key, value in totals.items():
        print(f"{key}: {value}")
    if not args.apply:
        print("Run again with --apply to perform searches and update MongoDB.")


if __name__ == "__main__":
    backfill()
