"""Backfill fixed-range volume profiles into existing daily webhook documents.

Only documents dated 2026-12-30 or later are eligible. This script never
places orders and only updates volume_profile fields in the two stored arrays.
"""
import argparse
import logging
import sys
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pymongo import ASCENDING

import main

CUTOFF_DATE = "2026-12-30"
logger = logging.getLogger("volume_profile_backfill")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", help="Process one YYYY-MM-DD document only")
    parser.add_argument("--force", action="store_true", help="Recalculate profiles even when already successful")
    parser.add_argument("--dry-run", action="store_true", help="Calculate and report without writing MongoDB")
    return parser.parse_args()


def valid_date(value):
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return True
    except (TypeError, ValueError):
        return False


def profile_is_complete(record):
    profile = record.get("volume_profile")
    return isinstance(profile, dict) and profile.get("status") == "success"


def main_run():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()
    if args.date and not valid_date(args.date):
        raise SystemExit("--date must use YYYY-MM-DD")
    if args.date and args.date < CUTOFF_DATE:
        raise SystemExit(f"Date is before eligible cutoff {CUTOFF_DATE}; nothing processed")

    collection = main.daily_webhook_collection()
    query = {"_id": {"$gte": args.date or CUTOFF_DATE}}
    if args.date:
        query = {"_id": args.date}
    documents = collection.find(query).sort("_id", ASCENDING)

    totals = {"documents": 0, "processed": 0, "skipped": 0, "success": 0, "failed": 0}
    for document in documents:
        document_date = str(document.get("_id") or "")
        if document_date < CUTOFF_DATE:
            continue
        totals["documents"] += 1
        searches = document.get("instrument_searches")
        raw_requests = document.get("raw_requests")
        searches = [dict(x) for x in searches if isinstance(x, dict)] if isinstance(searches, list) else []
        raw_requests = [dict(x) for x in raw_requests if isinstance(x, dict)] if isinstance(raw_requests, list) else []
        raw_by_id = {x.get("request_id"): x for x in raw_requests if x.get("request_id")}

        changed = False
        for search in searches:
            request_id = search.get("request_id")
            raw = raw_by_id.get(request_id, {})
            merged = dict(raw)
            merged.update(search)
            merged.setdefault("date", document_date)
            merged.setdefault("st_time", raw.get("st_time"))
            if not merged.get("instrument_key") or not merged.get("st_time"):
                totals["skipped"] += 1
                logger.warning("skip missing instrument/timestamp date=%s request_id=%s", document_date, request_id)
                continue
            if not args.force and profile_is_complete(search):
                # Keep the stored successful calculation and synchronize the raw copy.
                if raw and raw.get("volume_profile") != search.get("volume_profile"):
                    raw["volume_profile"] = search["volume_profile"]
                    changed = True
                totals["skipped"] += 1
                continue

            is_today = document_date == main.current_ist().date().isoformat()
            result = main.fetch_candle_data_for_record(merged, historical=not is_today)
            profile = result.get("volume_profile")
            totals["processed"] += 1
            if isinstance(profile, dict) and profile.get("status") == "success":
                totals["success"] += 1
                search["volume_profile"] = profile
                search["volume_profile_backfilled"] = True
                if raw:
                    raw["volume_profile"] = profile
                    raw["volume_profile_backfilled"] = True
                changed = True
                logger.info(
                    "profile success date=%s request_id=%s instrument=%s bars=%s source=%s POC=%s VAH=%s VAL=%s",
                    document_date, request_id, merged.get("instrument_key"),
                    profile.get("bars_used"), profile.get("calculation_source"),
                    profile.get("poc"), profile.get("vah"), profile.get("val"),
                )
            else:
                totals["failed"] += 1
                failure = profile if isinstance(profile, dict) else {"status": "error", "reason": "missing_profile_result"}
                search["volume_profile"] = failure
                if raw:
                    raw["volume_profile"] = failure
                changed = True
                logger.warning(
                    "profile failed date=%s request_id=%s instrument=%s result=%s",
                    document_date, request_id, merged.get("instrument_key"), failure,
                )

        if changed and not args.dry_run:
            collection.update_one(
                {"_id": document["_id"]},
                {"$set": {"instrument_searches": searches, "raw_requests": raw_requests}},
            )
            logger.info("updated MongoDB document date=%s", document_date)
        elif changed:
            logger.info("dry-run: document would be updated date=%s", document_date)

    logger.info("backfill summary %s", totals)
    return totals


if __name__ == "__main__":
    main_run()
