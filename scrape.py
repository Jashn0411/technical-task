#!/usr/bin/env python3
"""Command-line entry point for review collection.

  python scrape.py                       # incremental update, all four properties
  python scrape.py --mode full           # walk every page (initial backfill)
  python scrape.py --property paddington --max-pages 5
  python scrape.py --browser             # use headless Chromium if plain requests are blocked
  python scrape.py --import-csv export.csv --property paddington   # manual / extranet export
  python scrape.py --export-csv data/sample_reviews.csv
"""
import argparse
import logging
import sys

import pandas as pd

from azzurro import db
from azzurro.config import DEFAULT_DB, PROPERTIES, PROPERTY_BY_KEY
from azzurro.quality import validate_and_build
from azzurro.scraper import Fetcher, run


def import_csv(conn, path: str, property_key: str) -> None:
    """Fallback ingestion: CSV with columns review_date, rating and review_text (or positive_text/negative_text)."""
    prop = PROPERTY_BY_KEY[property_key]
    df = pd.read_csv(path).fillna("")
    rows, rejected = [], 0
    for rec in df.to_dict("records"):
        raw = {**rec, "rating": rec.get("rating") or None, "body": rec.get("review_text", rec.get("body", ""))}
        if raw["review_date"]:
            raw["review_date"] = pd.to_datetime(raw["review_date"]).strftime("%Y-%m-%d")
        row, _ = validate_and_build(raw, prop, source="csv")
        rows.append(row) if row else None
        rejected += row is None
    print(f"CSV: {len(rows)} valid, {rejected} rejected, {db.insert_reviews(conn, rows)} new")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--mode", choices=["incremental", "full"], default="incremental")
    ap.add_argument("--property", action="append", choices=[p.key for p in PROPERTIES])
    ap.add_argument("--max-pages", type=int, default=60)
    ap.add_argument("--browser", action="store_true", help="fetch via headless Chromium (Playwright)")
    ap.add_argument("--import-csv"), ap.add_argument("--export-csv")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s")
    conn = db.connect(a.db)

    if a.import_csv:
        if not a.property or len(a.property) != 1:
            ap.error("--import-csv needs exactly one --property")
        import_csv(conn, a.import_csv, a.property[0])
    elif not a.export_csv:
        fetcher = Fetcher(use_browser=a.browser)
        try:
            results = run(conn, fetcher, a.property, a.mode, a.max_pages)
        finally:
            fetcher.close()
        for key, r in results.items():
            print(f"{key:16} {r['status']:7} " + (f"pages={r['pages']} found={r['found']} new={r['inserted']} "
                  f"rejected={r['rejected']}" if r["status"] == "ok" else r["error"]))
        if all(r["status"] == "failed" for r in results.values()):
            return 2        # non-zero so cron/CI can alert
    if a.export_csv:
        db.load_reviews(conn).to_csv(a.export_csv, index=False)
        print(f"exported -> {a.export_csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
