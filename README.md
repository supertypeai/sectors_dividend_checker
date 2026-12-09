# Dividend Checker

IDX dividend scrapers run by GitHub Actions.

- `dividend_checker.py` - daily scrape into `idx_dividend`.
- `future_dividend_checker.py` - weekday scrape into `idx_upcoming_dividend`, then
  delete rows 14 days after payment date.

Data source: [sahamidx.com](https://sahamidx.com/?view=Stock.Cash.Dividend&path=Stock&field_sort=rg_ng_ex_date&sort_by=DESC&page=1)

## FX

- Explicit non-IDR amounts (`US$`, `S$`, `RM`, `€`, etc.) are converted to IDR using
  [conversion_rate.json](https://github.com/supertypeai/sectors_get_conversion_rate/blob/master/conversion_rate.json).
- Bare amounts are treated as IDR unless they are `<= 1e-4` of the symbol's previous
  `idx_dividend` value. Those are converted to IDR and flagged for review.
- `dividend` and `dividend_original` are stored in IDR.

## Failures

Rows that cannot be parsed, converted, or validated are collected. Valid rows are upserted
first, then the run raises at the end so GitHub Actions fails. Examples: `xstrix`, unknown
currency markers, missing rates, invalid previous dividends.

Upserts insert new rows and update existing rows on their primary key. Historical scrape
samples are in `records/`.

## Split-adjusted amounts

`dividend` is split-adjusted after the ex-date by the split checker. An existing row whose
symbol has an applied `idx_stock_split` after the ex-date is updated without `dividend`. A new
row for such a symbol is inserted with `dividend = dividend_original / cumulative split ratio`.

## Stale rows and catch-up

- Rows are keyed by `(symbol, ex-date)`, so a cancelled or rescheduled dividend leaves its old
  row. After the upsert, rows inside the scraped window that the source no longer lists are
  recorded in `state/stale_missing.json` (symbol|ex-date -> first day seen missing; the workflow
  commits it). A row is deleted (logged as `[STALE]`) only when it is still missing on a later
  day. Nothing is deleted when a row failed to parse or the scrape did not reach the window
  start. If more than `MAX_STALE_DELETES` (3) rows are confirmed, none is deleted and the run
  fails at the very end, after the yield and upcoming-dividend steps.
- The daily run looks back 30 days; the Sunday run sets `LAST_N_DAY=400` to repair anything
  missed or stale beyond that.
