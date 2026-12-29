#!/usr/bin/env python3
"""Compact existing instrument_search records without making external API calls.

Dry-run by default. Pass --apply to replace selected_instrument objects with
the approved nine-field projection. Both raw_requests and instrument_searches
arrays are handled. All other fields and daily document data are preserved.
"""
import argparse

from main import compact_selected_instrument, daily_webhook_collection
from core.logger import get_logger, log_safe_error

logger = get_logger(__file__)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write compacted instrument_search objects (otherwise dry-run).",
    )
    parser.add_argument(
        "--date",
        help="Process one IST daily document (YYYY-MM-DD); default: all documents.",
    )
    return parser.parse_args()


def compact_array(collection, document_id, field, entries, apply, totals):
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            continue
        search = entry.get("instrument_search")
        if not isinstance(search, dict):
            continue
        selected = search.get("selected_instrument")
        if not isinstance(selected, dict):
            continue

        compacted = compact_selected_instrument(selected)
        if compacted == selected:
            totals["already_compact"] += 1
            continue

        totals["candidates"] += 1
        if not apply:
            continue

        try:
            result = collection.update_one(
                {"_id": document_id},
                {"$set": {
                    f"{field}.{index}.instrument_search.selected_instrument": compacted
                }},
            )
            if result.matched_count == 1:
                totals["updated"] += 1
                logger.info(
                    "Instrument search compacted document=%s array=%s index=%s",
                    document_id, field, index,
                )
            else:
                totals["write_failures"] += 1
                logger.error(
                    "Compaction write missed document=%s array=%s index=%s",
                    document_id, field, index,
                )
        except Exception as exc:
            totals["write_failures"] += 1
            log_safe_error(logger, "Instrument search compaction", exc, __file__)
            logger.error(
                "Compaction failed document=%s array=%s index=%s",
                document_id, field, index,
            )


def main():
    args = parse_args()
    collection = daily_webhook_collection()
    query = {
        "$or": [
            {"raw_requests.instrument_search.selected_instrument": {"$exists": True}},
            {"instrument_searches.instrument_search.selected_instrument": {"$exists": True}},
        ]
    }
    if args.date:
        query["_id"] = args.date

    totals = {
        "documents": 0,
        "candidates": 0,
        "already_compact": 0,
        "updated": 0,
        "write_failures": 0,
    }

    for document in collection.find(query).sort("_id", 1):
        totals["documents"] += 1
        document_id = document.get("_id")
        compact_array(
            collection, document_id, "raw_requests",
            document.get("raw_requests", []), args.apply, totals,
        )
        compact_array(
            collection, document_id, "instrument_searches",
            document.get("instrument_searches", []), args.apply, totals,
        )

    logger.info("Instrument search compaction summary apply=%s totals=%s", args.apply, totals)
    print("COMPACTION COMPLETE" if args.apply else "DRY RUN — no database changes made.")
    for key, value in totals.items():
        print(f"{key}: {value}")
    if not args.apply:
        print("Run again with --apply to compact the stored instrument records.")


if __name__ == "__main__":
    main()
