"""Yield maintenance shared by the scrapers and the repair scripts.

yield = dividend / mean(close of the ex-date's calendar year), prices read from
idx_daily_data through the idx_mean_close_yearly view — the same series the
product displays, so a stored yield is always reproducible from stored data.

Splits are adjusted on both legs (prices and dividend) by update_data_after_split,
bonuses are left as-reported on both legs, so a bonus-affected row is a normal
target here. (The old yfinance basis did adjust Close for bonus shares and had to
skip those rows; idx_daily_data does not, so there is nothing to defer.)

Rows recomputed:
  - split-affected: an applied idx_stock_split row with split.date > ex_date
  - yield IS NULL
  - prior-year rows still on a partial-year basis: ex-date year is
    current_year - 1 and updated_on predates Jan 1 of the following year
"""
import datetime as dt
import logging
from collections import defaultdict, Counter
from zoneinfo import ZoneInfo

TARGET_TOLERANCE = 0.05
RELATIVE_SKIP = 1e-5    # ignore moves smaller than this relative to the stored value
ABS_SKIP = 3e-6         # ...or this in absolute terms (the column rounds to 7 dp)
_LOCAL_TIMEZONE = "Asia/Bangkok"  # same day boundary as the upcoming scraper's delete

_log = logging.getLogger(__name__)


def fetch_all(client, table, columns):
    """Page a table with a deterministic sort, so offset paging cannot skip rows.

    idx_ca_bonus keys its date as ex_date; everything else uses date.
    """
    fields = {field.strip() for field in columns.split(",")}
    tiebreak = "date" if "date" in fields else "ex_date"
    if tiebreak not in fields:
        raise ValueError(f"fetch_all({table}) needs a 'date' or 'ex_date' column "
                         "for stable pagination")
    rows, start = [], 0
    while True:
        batch = (client.from_(table).select(columns).order("symbol")
                 .order(tiebreak).range(start, start + 999).execute().data)
        rows += batch
        if len(batch) < 1000:
            return rows
        start += 1000


def index_by_symbol(rows):
    grouped = defaultdict(list)
    for row in rows:
        grouped[row["symbol"]].append(row)
    return grouped


def split_factor(row, splits_by_symbol, log=_log.info):
    factor = 1.0
    for split in splits_by_symbol.get(row["symbol"], []):
        if split["date"] > row["date"]:
            ratio = float(split["split_ratio"])
            if ratio <= 0:
                log(f"[YIELD] ignoring split with ratio {ratio} "
                    f"({row['symbol']} {split['date']})")
                continue
            factor /= ratio
    return factor


def select_targets(dividends, splits, current_year):
    splits_by_symbol = index_by_symbol(splits)
    targets = {}

    def add(row, reason):
        targets.setdefault((row["symbol"], row["date"]), {**row, "reason": reason})

    for row in dividends:
        if row["dividend"] is None:
            continue
        if split_factor(row, splits_by_symbol) != 1.0:
            add(row, "split")
        if row["yield"] is None:
            add(row, "null")
        year = int(row["date"][:4])
        if (year == current_year - 1 and row["yield"] is not None
                and (row["updated_on"] or "")[:10] < f"{year + 1}-01-01"):
            add(row, "prior-year")
    return list(targets.values())


def year_backfill_targets(dividends, targets, year):
    """Every dividend row of `year` not already selected — the one-off basis repin.

    The daily rules only pick split-affected, NULL and not-yet-settled prior-year
    rows, so a plain year keeps whatever basis it has until #5 rewrites it.
    """
    planned = {(row["symbol"], row["date"]) for row in targets}
    forced = [{**row, "reason": "backfill"} for row in dividends
              if row["dividend"] is not None and row["date"][:4] == str(year)
              and (row["symbol"], row["date"]) not in planned]
    return targets + forced


def fetch_mean_closes(client, pairs, log=_log.info):
    """mean close per (symbol, year) from idx_daily_data; no history → no_price.

    Reads the idx_mean_close_yearly view (one row per symbol-year, date = Jan 1)
    instead of the 1.4M-row table: the aggregate runs server-side.
    """
    wanted = set(pairs)
    if not wanted:
        return {}, []
    rows = fetch_all(client, "idx_mean_close_yearly", "symbol,date,mean_close")
    means = {(row["symbol"], int(row["date"][:4])): float(row["mean_close"])
             for row in rows
             if row["mean_close"] and (row["symbol"], int(row["date"][:4])) in wanted}
    no_price = sorted(key for key in wanted if key not in means)
    log(f"[YIELD] priced {len(means)}/{len(wanted)} symbol-years from idx_daily_data")
    return means, no_price


def is_change(new_yield, old_yield):
    """True when the recomputed yield differs beyond the column's storage noise."""
    if old_yield is None:
        return True
    return abs(new_yield - old_yield) > max(ABS_SKIP, RELATIVE_SKIP * abs(old_yield))


def build_plan(client, targets, log=_log.info):
    means, no_price = fetch_mean_closes(
        client, {(row["symbol"], int(row["date"][:4])) for row in targets}, log=log)
    plan, missing = [], []
    for row in targets:
        mean_close = means.get((row["symbol"], int(row["date"][:4])))
        if not mean_close or mean_close <= 0:
            missing.append(row)
            continue
        new_yield = round(float(row["dividend"]) / mean_close, 10)
        old_yield = row["yield"]
        stamp_only = False
        if old_yield is not None and not is_change(new_yield, old_yield):
            # A prior-year row is only a target because it was computed mid-year.
            # Restamp it so updated_on settles it out of the trigger; otherwise every
            # run refetches prices for rows that never move. stamp_only keeps the
            # stored value untouched: old_yield comes back from PostgREST rounded to
            # 6 significant digits (the column is real), so writing it back would
            # shift the stored float4 by one ulp.
            if row["reason"] != "prior-year":
                continue
            new_yield = old_yield
            stamp_only = True
        plan.append({
            "symbol": row["symbol"],
            "date": row["date"],
            "reason": row["reason"],
            "dividend": row["dividend"],
            "mean_close": round(mean_close, 4),
            "old_yield": old_yield,
            "new_yield": round(new_yield, 10),
            "stamp_only": stamp_only,
            "old_updated_on": row["updated_on"],
        })
    return plan, missing, no_price, means


def apply_yields(client, plan, now, log=_log.info):
    """PATCH each row by (symbol, date); return the number of rows actually updated.

    A partial-column upsert cannot work here: Postgres validates NOT NULL on the
    proposed tuple before ON CONFLICT runs, and idx_dividend has NOT NULL columns
    this payload does not carry.

    update() defaults to `returning=representation`, so the response carries the
    rows PostgREST actually touched. Checking it is the whole point: with RLS
    blocking the key, PostgREST still answers 200 and an unchecked run reports
    every row as written while the table stays untouched.

    Raising mid-plan leaves a partial write. `repair_yields.py` dumps the plan
    before applying (so --undo covers it) and the daily job recomputes from source,
    so a rerun converges; nothing here is half-applied silently.
    """
    written = 0
    for row in plan:
        payload = {"updated_on": now}
        if not row.get("stamp_only"):
            payload["yield"] = row["new_yield"]
        updated = (client.table("idx_dividend")
                   .update(payload)
                   .eq("symbol", row["symbol"]).eq("date", row["date"])
                   .execute().data)
        if not updated:
            raise RuntimeError(
                f"PATCH {row['symbol']} {row['date']} matched 0 rows — the key has no "
                "write access (RLS blocks anon; the pipelines use the service key). "
                f"{written} row(s) already written this run; roll back with --undo.")
        written += 1
        if written % 200 == 0:
            log(f"[YIELD] updated {written}/{len(plan)}")
    return written


def compute_and_upsert_yields(client, current_year=None, log=_log.info):
    """Recompute every stale yield and write it. Returns (written, no_price_rows).

    Split-affected rows stay targets forever (the split join is structural), so
    each run refetches the means for them: ~200 symbol-years, one indexed read of
    the idx_mean_close_yearly view. Writes are suppressed by is_change; drop the
    split trigger only if that read ever needs to go away.
    """
    current_year = current_year or dt.date.today().year
    dividends = fetch_all(client, "idx_dividend", "symbol,date,dividend,yield,updated_on")
    splits = [s for s in fetch_all(client, "idx_stock_split", "symbol,date,split_ratio,applied_on")
              if s["applied_on"]]

    targets = select_targets(dividends, splits, current_year)
    if not targets:
        log("[YIELD] nothing to recompute")
        return 0, []

    plan, missing, _no_price, _means = build_plan(client, targets, log=log)
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    written = apply_yields(client, plan, now, log=log)
    log(f"[YIELD] targets={len(targets)} {dict(Counter(t['reason'] for t in targets))} "
        f"written={written} no_price={len(missing)}")
    return written, missing


def sync_upcoming_dividends(client, retention_days=14, log=_log.info):
    # 14 mirrors _RETENTION_PERIOD in future_dividend_checker.py; that module
    # builds a Supabase client at import, so the value is duplicated on purpose.
    """Copy idx_dividend.dividend into idx_upcoming_dividend.dividend_amount.

    idx_dividend is the source of truth once an ex-date passes; the upcoming row
    freezes as soon as it leaves the scrape window (ITMG/MEDC 2026-11-11 drifted
    until this ran). Update-only: rows past retention are left to the delete.
    """
    cutoff = (dt.datetime.now(ZoneInfo(_LOCAL_TIMEZONE)).date()
              - dt.timedelta(days=retention_days)).isoformat()
    upcoming = (client.from_("idx_upcoming_dividend")
                .select("symbol,ex_date,dividend_amount")
                .gte("payment_date", cutoff).execute().data) or []
    if not upcoming:
        return 0

    sources = {}
    symbols = sorted({row["symbol"] for row in upcoming})
    for start in range(0, len(symbols), 100):
        chunk = symbols[start:start + 100]
        rows = (client.from_("idx_dividend").select("symbol,date,dividend")
                .in_("symbol", chunk).execute().data) or []
        for row in rows:
            sources[(row["symbol"], row["date"])] = row["dividend"]

    updated = 0
    for row in upcoming:
        source = sources.get((row["symbol"], row["ex_date"]))
        if source is None or row["dividend_amount"] is None:
            continue
        if abs(float(source) - float(row["dividend_amount"])) <= 1e-9:
            continue
        (client.table("idx_upcoming_dividend")
         .update({"dividend_amount": source})
         .eq("symbol", row["symbol"]).eq("ex_date", row["ex_date"]).execute())
        updated += 1
        log(f"[SYNC] {row['symbol']} {row['ex_date']} "
            f"{row['dividend_amount']} -> {source}")
    return updated
