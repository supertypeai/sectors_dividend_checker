"""One-off: insert the AALI.JK 2025-10-03 dividend that is missing from idx_dividend.

It is older than the checker's 400-day catch-up window, so no scheduled run
reaches it. Values are taken from the source listing (Rp123, cum 2025-10-02,
recording 2025-10-06, payment 2025-10-24). `yield` is left NULL for the yield
step of the next dividend_checker run to fill. Dry run unless --apply is given.

Usage: python repair_aali_2025_10_03.py [--apply]
"""
import argparse
import os

from dotenv import load_dotenv
from supabase import create_client

from yield_helper import fetch_all, index_by_symbol, split_factor

load_dotenv()

ROW = {
    "symbol": "AALI.JK",
    "date": "2025-10-03",
    "dividend_original": 123,
    "dividend": 123,
    "cum_date": "2025-10-02",
    "recording_date": "2025-10-06",
    "payment_date": "2025-10-24",
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    apply = parser.parse_args().apply

    client = create_client(os.getenv("SUPABASE_URL"), os.getenv("SUPABASE_KEY"))
    existing = (client.table("idx_dividend").select("symbol,date")
                .eq("symbol", ROW["symbol"]).eq("date", ROW["date"]).execute().data)
    if existing:
        print("row already exists, nothing to do")
        return

    splits = index_by_symbol([
        split for split in fetch_all(client, "idx_stock_split", "symbol,date,split_ratio,applied_on")
        if split["applied_on"]
    ])
    row = {**ROW, "dividend": round(ROW["dividend_original"] * split_factor(ROW, splits), 10)}
    print(("inserting " if apply else "would insert ") + str(row))
    if apply:
        client.table("idx_dividend").insert(row).execute()


if __name__ == "__main__":
    main()
