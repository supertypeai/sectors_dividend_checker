"""Read-only tests for the dividend scrapers.

No network and no database: ``requests.get`` is faked and the Supabase client is
replaced by FakeClient, which records upsert payloads and raises on insert,
update and delete. If the pipeline ever tries to write through a path other than
upsert, these tests fail loudly instead of touching the live DB.
"""

import json
import os
import pathlib
import sys

import pytest

REPO = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_KEY", "dummy-key")

import supabase  # noqa: E402


class WriteAttempted(AssertionError):
    """Raised when the code under test tries to insert/update/delete."""


class FakeResult:
    def __init__(self, data=None, count=None):
        self.data = [] if data is None else data
        self.count = len(self.data) if count is None else count


class FakeSelect:
    def __init__(self, client, table):
        self.client = client
        self.table = table

    def select(self, *args, **kwargs):
        return self

    def eq(self, *args, **kwargs):
        return self

    def order(self, *args, **kwargs):
        return self

    def limit(self, *args, **kwargs):
        return self

    gte = lte = range = limit

    def execute(self):
        return FakeResult(self.client.select_data.get(self.table, []))


class FakeTable:
    def __init__(self, client, name):
        self.client = client
        self.name = name

    def select(self, *args, **kwargs):
        return FakeSelect(self.client, self.name)

    def upsert(self, data, on_conflict=None):
        self._pending = {
            "table": self.name, "data": list(data), "on_conflict": on_conflict
        }
        return self

    def execute(self):
        if getattr(self, "_pending", None):
            self.client.upserts.append(self._pending)
            self._pending = None
        return FakeResult([])

    def insert(self, data):
        raise WriteAttempted("insert is not expected in these tests")

    def update(self, data):
        if not self.client.allow_row_writes:
            raise WriteAttempted("update is not expected in these tests")
        return FakeRowWrite(self.client.updates, self.name, data, self.client)

    def delete(self):
        if not self.client.allow_row_writes:
            raise WriteAttempted("delete is not expected in these tests")
        return FakeRowWrite(self.client.deletes, self.name, None)


class FakeRowWrite:
    def __init__(self, log, table, data, client=None):
        self.log, self.entry = log, {"table": table, "data": data, "where": {}}
        self.client = client

    def eq(self, column, value):
        self.entry["where"][column] = value
        return self

    def execute(self):
        # PostgREST replies with the touched rows (returning=representation), and
        # with an empty body when RLS filtered the row away.
        self.log.append(self.entry)
        if self.client is not None and self.client.update_returns_empty:
            return FakeResult([])
        return FakeResult([{"symbol": self.entry["where"].get("symbol")}])


class FakeClient:
    def __init__(self):
        self.upserts = []
        self.updates = []
        self.deletes = []
        self.allow_row_writes = False
        self.update_returns_empty = False
        self.select_data = {
            "idx_company_profile": [{"symbol": "ABCD.JK"}],
            "idx_dividend": [],
            "idx_stock_split": [],
        }

    def from_(self, table):
        return FakeTable(self, table)

    def table(self, table):
        return FakeTable(self, table)


_FAKE = FakeClient()
# Patch before importing the future checker: it builds a client at import time.
supabase.create_client = lambda *args, **kwargs: _FAKE

import dividend_checker  # noqa: E402
import future_dividend_checker  # noqa: E402


@pytest.fixture(autouse=True, scope="session")
def no_network():
    """Hard guarantee: any attempt to open a socket fails the test run."""
    import socket

    original = socket.socket

    def blocked(*args, **kwargs):
        raise RuntimeError("network access is disabled in these tests")

    socket.socket = blocked
    yield
    socket.socket = original


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(dividend_checker.time, "sleep", lambda *_: None)
    monkeypatch.setattr(future_dividend_checker.time, "sleep", lambda *_: None)


class Resp:
    def __init__(self, text, status=200):
        self.text = text
        self.status_code = status


ROW = """<table><tr>
<td data-header="Nama">ABCD</td>
<td data-header="Amount">10</td>
<td data-header="Ex Date">15-Nov-2026</td>
<td data-header="Payment Date">20-Nov-2026</td>
<td data-header="Recording Date">13-Nov-2026</td>
<td data-header="Cum Date">12-Nov-2026</td>
</tr></table>"""
OLD_ROW = ROW.replace("15-Nov-2026", "01-Jan-2026")
EMPTY = "<table></table>"


def make_checker():
    checker = dividend_checker.DividendChecker(_FAKE)
    checker.start_date = "2026-11-01"
    checker.end_date = "2026-11-30"
    _FAKE.upserts.clear()
    _FAKE.updates.clear()
    _FAKE.deletes.clear()
    _FAKE.allow_row_writes = False
    _FAKE.select_data["idx_dividend"] = []
    _FAKE.select_data["idx_stock_split"] = []
    return checker


# --------------------------------------------------------------------- scraping
def test_page_one_empty_raises(monkeypatch):
    checker = make_checker()
    monkeypatch.setattr(dividend_checker.requests, "get", lambda *a, **k: Resp(EMPTY))

    with pytest.raises(RuntimeError, match="Page 1 returned no dividend rows"):
        checker.get_dividend_records()


def test_challenge_page_is_reported_and_retried(monkeypatch):
    checker = make_checker()
    challenge = "<html><script>window.location.reload()</script></html>"
    monkeypatch.setattr(
        dividend_checker.requests, "get", lambda *a, **k: Resp(challenge)
    )

    with pytest.raises(RuntimeError, match="anti-bot JS challenge page"):
        checker.get_dividend_records()

def test_retry_does_not_duplicate_accumulated_records(monkeypatch):
    checker = make_checker()
    calls = {"n": 0}

    def fake_get(url, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return Resp(ROW)          # attempt 1, page 1: one dividend
        if calls["n"] == 2:
            return Resp("", status=500)  # attempt 1, page 2: blows up -> retry
        if int(url.rsplit("page/", 1)[1]) == 1:
            return Resp(ROW)          # attempt 2, page 1: same dividend again
        return Resp(EMPTY)            # attempt 2, page 2: end of listing

    monkeypatch.setattr(dividend_checker.requests, "get", fake_get)

    checker.get_dividend_records()

    assert len(checker.retrieved_records) == 1
    assert checker.retrieved_records[0]["symbol"] == "ABCD.JK"


def test_empty_window_is_not_an_error(monkeypatch):
    checker = make_checker()
    monkeypatch.setattr(dividend_checker.requests, "get", lambda *a, **k: Resp(OLD_ROW))

    checker.get_dividend_records()

    assert checker.retrieved_records == []


def test_page_with_only_unlisted_symbols_is_not_an_error(monkeypatch):
    """Rows exist but all belong to symbols outside idx_company_profile."""
    checker = make_checker()
    monkeypatch.setattr(
        dividend_checker.requests,
        "get",
        lambda url, **k: Resp(ROW.replace(">ABCD<", ">ZZZZ<"))
        if int(url.rsplit("page/", 1)[1]) == 1
        else Resp(EMPTY),
    )

    checker.get_dividend_records()

    assert checker.retrieved_records == []
    assert checker.failed_records == []


def test_all_attempts_exhausted_raises(monkeypatch):
    checker = make_checker()
    monkeypatch.setattr(
        dividend_checker.requests, "get", lambda *a, **k: Resp("", status=503)
    )

    with pytest.raises(RuntimeError, match="Failed to fetch dividends after 5 attempts"):
        checker.get_dividend_records()


# ---------------------------------------------------------------------- upserts
def test_upsert_dedupes_on_symbol_date():
    checker = make_checker()
    checker.retrieved_records = [
        {"symbol": "ABCD.JK", "date": "2026-11-15", "dividend": 10},
        {"symbol": "ABCD.JK", "date": "2026-11-15", "dividend": 12},
        {"symbol": "ABCD.JK", "date": "2026-11-20", "dividend": 7},
    ]

    checker.upsert_to_db()

    assert len(_FAKE.upserts) == 1
    payload = _FAKE.upserts[0]
    assert payload["table"] == "idx_dividend"
    assert payload["on_conflict"] == "symbol,date"
    assert len(payload["data"]) == 2
    kept = [row["dividend"] for row in payload["data"] if row["date"] == "2026-11-15"]
    assert kept == [12], "last record for a duplicate key must win"


def test_upsert_collapses_three_identical_keys():
    checker = make_checker()
    checker.retrieved_records = [
        {"symbol": "ABCD.JK", "date": "2026-11-15", "dividend": value}
        for value in (5, 10, 15)
    ]

    checker.upsert_to_db()

    payload = _FAKE.upserts[0]
    assert len(payload["data"]) == 1
    assert payload["data"][0]["dividend"] == 15


def test_upsert_never_overwrites_dividend_of_split_symbol():
    checker = make_checker()
    _FAKE.allow_row_writes = True
    _FAKE.select_data["idx_dividend"] = [{"symbol": "ABCD.JK", "date": "2026-11-15"}]
    _FAKE.select_data["idx_stock_split"] = [
        {"symbol": "ABCD.JK", "date": "2026-12-01", "split_ratio": 5, "applied_on": "2026-12-02"}
    ]
    checker.retrieved_records = [
        {"symbol": "ABCD.JK", "date": "2026-11-15", "dividend": 50, "dividend_original": 50},
        {"symbol": "ABCD.JK", "date": "2026-11-20", "dividend": 7, "dividend_original": 7},
    ]

    checker.upsert_to_db()

    assert [row["date"] for row in _FAKE.upserts[0]["data"]] == ["2026-11-20"]
    assert len(_FAKE.updates) == 1
    update = _FAKE.updates[0]
    assert update["where"] == {"symbol": "ABCD.JK", "date": "2026-11-15"}
    assert "dividend" not in update["data"] and update["data"]["dividend_original"] == 50


def test_new_row_of_split_symbol_is_inserted_split_adjusted():
    checker = make_checker()
    _FAKE.select_data["idx_stock_split"] = [
        {"symbol": "ABCD.JK", "date": "2026-12-01", "split_ratio": 20, "applied_on": "2026-12-02"},
        {"symbol": "ABCD.JK", "date": "2026-12-10", "split_ratio": 2, "applied_on": "2026-12-11"},
        {"symbol": "ABCD.JK", "date": "2027-01-01", "split_ratio": 5, "applied_on": None},
    ]
    checker.retrieved_records = [
        {"symbol": "ABCD.JK", "date": "2026-11-20", "dividend": 400, "dividend_original": 400},
        {"symbol": "ABCD.JK", "date": "2026-12-05", "dividend": 8, "dividend_original": 8},
    ]

    checker.upsert_to_db()

    rows = {row["date"]: row for row in _FAKE.upserts[0]["data"]}
    assert rows["2026-11-20"]["dividend"] == pytest.approx(10.0)
    assert rows["2026-11-20"]["dividend_original"] == 400
    assert rows["2026-12-05"]["dividend"] == pytest.approx(4.0)
    assert _FAKE.updates == []


def test_upsert_updates_dividend_of_unsplit_existing_row():
    checker = make_checker()
    _FAKE.select_data["idx_dividend"] = [{"symbol": "ABCD.JK", "date": "2026-11-15"}]
    checker.retrieved_records = [
        {"symbol": "ABCD.JK", "date": "2026-11-15", "dividend": 50, "dividend_original": 50},
    ]

    checker.upsert_to_db()

    assert _FAKE.upserts[0]["data"][0]["dividend"] == 50


# ------------------------------------------------------------------ stale rows
def stale_checker(db_rows, scraped_dates, covered_from="2026-11-01", state=None, tmp_path=None):
    checker = make_checker()
    _FAKE.allow_row_writes = True
    _FAKE.select_data["idx_dividend"] = db_rows
    checker.covered_from = covered_from
    checker.retrieved_records = [{"symbol": "ABCD.JK", "date": d} for d in scraped_dates]
    checker.stale_state_path = str(STATE_DIR / f"state{len(list(STATE_DIR.iterdir()))}.json")
    if state is not None:
        pathlib.Path(checker.stale_state_path).write_text(json.dumps(state))
    return checker


@pytest.fixture(autouse=True)
def state_dir(tmp_path, monkeypatch):
    global STATE_DIR
    STATE_DIR = tmp_path


def run_twice(checker, rows):
    """Two consecutive daily runs against the same state file."""
    checker.delete_stale_rows(today="2026-11-25")
    first = list(_FAKE.deletes)
    _FAKE.deletes.clear()
    second_run = stale_checker(rows, [r["date"] for r in checker.retrieved_records])
    second_run.stale_state_path = checker.stale_state_path
    second_run.delete_stale_rows(today="2026-11-26")
    return first, list(_FAKE.deletes), second_run


def test_row_missing_on_two_runs_is_deleted_only_on_the_second():
    rows = [{"symbol": "ABCD.JK", "date": "2026-11-10"}, {"symbol": "ABCD.JK", "date": "2026-11-20"}]
    checker = stale_checker(rows, ["2026-11-20"])

    first, second, checker2 = run_twice(checker, rows)

    assert first == []
    assert [d["where"] for d in second] == [{"symbol": "ABCD.JK", "date": "2026-11-10"}]
    assert json.loads(pathlib.Path(checker.stale_state_path).read_text()) == {}


def test_row_back_on_the_source_resets_its_state():
    rows = [{"symbol": "ABCD.JK", "date": "2026-11-10"}]
    checker = stale_checker(rows, [])
    checker.delete_stale_rows(today="2026-11-25")
    back = stale_checker(rows, ["2026-11-10"])
    back.stale_state_path = checker.stale_state_path

    back.delete_stale_rows(today="2026-11-26")

    assert _FAKE.deletes == []
    assert json.loads(pathlib.Path(back.stale_state_path).read_text()) == {}


def test_same_day_second_run_does_not_delete():
    rows = [{"symbol": "ABCD.JK", "date": "2026-11-10"}]
    checker = stale_checker(rows, [])
    checker.delete_stale_rows(today="2026-11-25")
    checker.delete_stale_rows(today="2026-11-25")

    assert _FAKE.deletes == []


def test_state_outside_this_runs_coverage_is_kept():
    checker = stale_checker([], [], covered_from="2026-11-01",
                            state={"ABCD.JK|2026-05-10": "2026-11-24"})

    checker.delete_stale_rows(today="2026-11-25")

    assert json.loads(pathlib.Path(checker.stale_state_path).read_text()) == {"ABCD.JK|2026-05-10": "2026-11-24"}


def test_unknown_coverage_leaves_state_untouched():
    checker = stale_checker([], [], covered_from=None, state={"ABCD.JK|2026-11-10": "2026-11-24"})

    checker.delete_stale_rows(today="2026-11-25")

    assert json.loads(pathlib.Path(checker.stale_state_path).read_text()) == {"ABCD.JK|2026-11-10": "2026-11-24"}


def test_nothing_deleted_when_scrape_coverage_is_unknown():
    checker = stale_checker([{"symbol": "ABCD.JK", "date": "2026-11-10"}], [], covered_from=None)

    checker.delete_stale_rows()

    assert _FAKE.deletes == []


def test_nothing_deleted_for_symbol_with_unparsed_row():
    checker = stale_checker([{"symbol": "ABCD.JK", "date": "2026-11-10"}], [])
    checker.failed_records = [{"symbol": "ABCD.JK", "ex_date": "2026-11-10", "error": "bad"}]

    checker.delete_stale_rows()

    assert _FAKE.deletes == []


def test_nothing_deleted_when_a_failure_has_no_symbol():
    checker = stale_checker([{"symbol": "ABCD.JK", "date": "2026-11-10"}], [])
    checker.failed_records = [{"symbol": None, "ex_date": None, "error": "bad"}]

    checker.delete_stale_rows()

    assert _FAKE.deletes == []


def test_mass_deletion_is_refused_and_alerts_at_the_end():
    rows = [{"symbol": "ABCD.JK", "date": f"2026-11-{d:02d}"} for d in range(1, 5)]
    checker = stale_checker(rows, [], state={f"ABCD.JK|2026-11-{d:02d}": "2026-11-24" for d in range(1, 5)})

    checker.delete_stale_rows(today="2026-11-25")

    assert _FAKE.deletes == []
    assert len(json.loads(pathlib.Path(checker.stale_state_path).read_text())) == 4
    with pytest.raises(RuntimeError, match="none deleted"):
        checker.raise_for_stale_alert()


def test_up_to_the_cap_is_deleted():
    rows = [{"symbol": "ABCD.JK", "date": f"2026-11-{d:02d}"} for d in range(1, 4)]
    checker = stale_checker(rows, [], state={f"ABCD.JK|2026-11-{d:02d}": "2026-11-24" for d in range(1, 4)})

    checker.delete_stale_rows(today="2026-11-25")

    assert len(_FAKE.deletes) == 3
    checker.raise_for_stale_alert()


def test_future_upsert_dedupes_on_symbol_payment_date():
    checker = future_dividend_checker.FutureDividendChecker(_FAKE)
    _FAKE.upserts.clear()
    checker.retrieved_records = [
        {"symbol": "ABCD.JK", "ex_date": "2026-11-15", "payment_date": "2026-11-20"},
        {"symbol": "ABCD.JK", "ex_date": "2026-11-16", "payment_date": "2026-11-20"},
    ]

    checker.upsert_to_db()

    payload = _FAKE.upserts[0]
    assert payload["table"] == "idx_upcoming_dividend"
    assert payload["on_conflict"] == "symbol,payment_date"
    assert len(payload["data"]) == 1


def test_future_checker_refetches_empty_window_three_times(monkeypatch):
    calls = {"n": 0}

    def empty_scrape(self, include_payment_date=True):
        calls["n"] += 1
        self.retrieved_records = []

    monkeypatch.setattr(
        dividend_checker.DividendChecker, "get_dividend_records", empty_scrape
    )
    checker = future_dividend_checker.FutureDividendChecker(_FAKE)

    checker.get_dividend_records()

    assert calls["n"] == 3


def test_future_checker_stops_refetching_when_rows_arrive(monkeypatch):
    calls = {"n": 0}

    def one_row_then_empty(self, include_payment_date=True):
        calls["n"] += 1
        self.retrieved_records = (
            [{"symbol": "ABCD.JK", "date": "2026-11-15", "dividend": 10,
              "dividend_original": 10, "payment_date": "2026-11-20"}]
            if calls["n"] == 1 else []
        )

    monkeypatch.setattr(
        dividend_checker.DividendChecker, "get_dividend_records", one_row_then_empty
    )
    checker = future_dividend_checker.FutureDividendChecker(_FAKE)

    checker.get_dividend_records()

    assert calls["n"] == 1
    assert checker.retrieved_records[0]["ex_date"] == "2026-11-15"
    assert checker.retrieved_records[0]["dividend_amount"] == 10


def test_future_checker_recovers_on_second_attempt(monkeypatch):
    calls = {"n": 0}

    def empty_then_row(self, include_payment_date=True):
        calls["n"] += 1
        self.retrieved_records = (
            []
            if calls["n"] == 1
            else [{"symbol": "ABCD.JK", "date": "2026-11-15", "dividend": 10,
                   "dividend_original": 10, "payment_date": "2026-11-20"}]
        )

    monkeypatch.setattr(
        dividend_checker.DividendChecker, "get_dividend_records", empty_then_row
    )
    checker = future_dividend_checker.FutureDividendChecker(_FAKE)

    checker.get_dividend_records()

    assert calls["n"] == 2
    assert checker.retrieved_records[0]["ex_date"] == "2026-11-15"


def test_future_checker_propagates_broken_source(monkeypatch):
    """A broken page 1 must fail the run, not be mistaken for an empty window."""

    def broken(self, include_payment_date=True):
        raise RuntimeError(
            "Page 1 returned no dividend rows; source layout changed or the "
            "request was blocked"
        )

    monkeypatch.setattr(
        dividend_checker.DividendChecker, "get_dividend_records", broken
    )
    checker = future_dividend_checker.FutureDividendChecker(_FAKE)

    with pytest.raises(RuntimeError, match="Page 1 returned no dividend rows"):
        checker.get_dividend_records()


# ------------------------------------------------------------------ fx helpers
def test_marked_currency_amount_is_converted(monkeypatch):
    monkeypatch.setattr(
        dividend_checker,
        "get_conversion_rates",
        lambda: {"USD": {"IDR": 16000.0, "SGD": 1.35}},
    )
    assert dividend_checker.parse_dividend_amount("US$ 0.5") == pytest.approx(8000.0)


def test_zero_amount_is_rejected(monkeypatch):
    monkeypatch.setattr(
        dividend_checker, "get_conversion_rates", lambda: {"USD": {"IDR": 16000.0}}
    )
    with pytest.raises(ValueError):
        dividend_checker.parse_dividend_amount("US$ 0")


# ------------------------------------------------------- read-only enforcement
def test_fake_client_blocks_writes():
    _FAKE.allow_row_writes = False
    for blocked in (
        lambda: _FAKE.table("idx_dividend").insert({"a": 1}),
        lambda: _FAKE.table("idx_dividend").update({"a": 1}),
        lambda: _FAKE.table("idx_dividend").delete(),
    ):
        with pytest.raises(WriteAttempted):
            blocked()


# ------------------------------------------------------------- yield selection
from yield_helper import (apply_yields, build_plan, fetch_mean_closes, select_targets,
                          split_factor, sync_upcoming_dividends,
                          year_backfill_targets)  # noqa: E402


def _div(symbol, date, dividend, yield_=0.02, updated_on="2024-01-05T00:00:00"):
    return {"symbol": symbol, "date": date, "dividend": dividend,
            "yield": yield_, "updated_on": updated_on}


def test_select_targets_marks_split_null_and_prior_year_rows():
    dividends = [
        _div("AAAA.JK", "2024-05-02", 100.0, yield_=None),          # split + null
        _div("BBBB.JK", "2025-05-02", 50.0, updated_on="2025-05-03"),  # partial year
        _div("CCCC.JK", "2024-05-02", 10.0, updated_on="2026-02-01"),  # settled
    ]
    splits = [{"symbol": "AAAA.JK", "date": "2024-08-01", "split_ratio": 2,
               "applied_on": "2024-08-01T00:00:00"}]
    targets = select_targets(dividends, splits, current_year=2026)
    reasons = {(t["symbol"], t["date"]): t["reason"] for t in targets}
    assert reasons == {("AAAA.JK", "2024-05-02"): "split",
                       ("BBBB.JK", "2025-05-02"): "prior-year"}


def test_select_targets_keeps_bonus_affected_rows():
    """idx_daily_data prices are not bonus-adjusted, so a bonus row is a normal target.

    The old yfinance basis adjusted Close for bonus shares and had to skip these;
    dropping that is what unblocks the 22 rows it used to defer.
    """
    dividends = [_div("KEJU.JK", "2024-05-06", 53.0),
                 _div("WGSH.JK", "2025-07-09", 1.0, updated_on="2025-07-14")]
    splits = [{"symbol": "KEJU.JK", "date": "2025-01-02", "split_ratio": 2,
               "applied_on": "2025-01-02T00:00:00"}]
    targets = select_targets(dividends, splits, current_year=2026)
    assert {(t["symbol"], t["date"]) for t in targets} == {
        ("KEJU.JK", "2024-05-06"), ("WGSH.JK", "2025-07-09")}


def test_fetch_mean_closes_reads_the_view_and_reports_missing_symbols():
    client = FakeClient()
    client.select_data["idx_mean_close_yearly"] = [
        {"symbol": "MEGA.JK", "date": "2025-01-01", "mean_close": 1720.4},
        {"symbol": "MEGA.JK", "date": "2026-01-01", "mean_close": None},
        {"symbol": "OTHER.JK", "date": "2025-01-01", "mean_close": 99.0},
    ]
    means, no_price = fetch_mean_closes(
        client, {("MEGA.JK", 2025), ("MEGA.JK", 2026), ("TURI.JK", 2025)},
        log=lambda *_: None)
    assert means == {("MEGA.JK", 2025): 1720.4}
    assert no_price == [("MEGA.JK", 2026), ("TURI.JK", 2025)]


def test_apply_yields_counts_rows_and_fails_when_a_patch_matches_nothing():
    """A 200 with no body means RLS dropped the row: that must not count as written."""
    client = FakeClient()
    client.allow_row_writes = True
    plan = [{"symbol": "AAAA.JK", "date": "2026-06-01", "new_yield": 0.02}]
    assert apply_yields(client, plan, "2026-12-10 00:00:00", log=lambda *_: None) == 1

    client.update_returns_empty = True
    try:
        apply_yields(client, plan, "2026-12-10 00:00:00", log=lambda *_: None)
    except RuntimeError as exc:
        assert "matched 0 rows" in str(exc)
    else:
        raise AssertionError("a zero-row PATCH must raise, not report success")


def test_restamp_row_patches_only_updated_on():
    """A within-noise prior-year row must not rewrite the stored float4."""
    client = FakeClient()
    client.allow_row_writes = True
    client.select_data["idx_mean_close_yearly"] = [
        {"symbol": "BBBB.JK", "date": "2025-01-01", "mean_close": 2500.0}]
    dividends = [_div("BBBB.JK", "2025-05-02", 50.0, yield_=0.02)]  # 50/2500 == 0.02
    targets = select_targets(dividends, [], current_year=2026)
    plan, _missing, _no_price, _means = build_plan(client, targets, log=lambda *_: None)
    assert [p["stamp_only"] for p in plan] == [True]
    apply_yields(client, plan, "2026-12-10 00:00:00", log=lambda *_: None)
    assert "yield" not in client.updates[-1]["data"]
    assert client.updates[-1]["data"]["updated_on"] == "2026-12-10 00:00:00"

def test_year_backfill_targets_adds_only_unselected_rows_of_that_year():
    dividends = [_div("AAAA.JK", "2026-01-05", 10.0),        # already a target (split)
                 _div("BBBB.JK", "2026-03-05", 10.0),        # plain 2026 row
                 _div("CCCC.JK", "2026-04-05", None),        # no dividend
                 _div("DDDD.JK", "2025-04-05", 10.0)]        # other year
    splits = [{"symbol": "AAAA.JK", "date": "2026-08-01", "split_ratio": 2,
               "applied_on": "2026-08-01T00:00:00"}]
    targets = select_targets(dividends, splits, current_year=2026)
    forced = year_backfill_targets(dividends, targets, "2026")
    added = {(t["symbol"], t["date"]) for t in forced} - {(t["symbol"], t["date"]) for t in targets}
    assert added == {("BBBB.JK", "2026-03-05")}
    assert all(t["reason"] == "split" for t in forced if t["symbol"] == "AAAA.JK")


def test_split_factor_ignores_zero_and_future_ratios():
    row = {"symbol": "BCIC.JK", "date": "2024-01-02"}
    splits = [{"symbol": "BCIC.JK", "date": "2024-02-01", "split_ratio": 0},
              {"symbol": "BCIC.JK", "date": "2024-03-01", "split_ratio": 2},
              {"symbol": "BCIC.JK", "date": "2023-01-01", "split_ratio": 4}]
    assert split_factor(row, {"BCIC.JK": splits}) == 0.5


class _SyncTable:
    def __init__(self, client, name):
        self.client, self.name = client, name

    def select(self, *args, **kwargs):
        return self

    def eq(self, *args, **kwargs):
        return self

    def gte(self, *args, **kwargs):
        return self

    def in_(self, *args, **kwargs):
        return self

    def update(self, values):
        self.client.pending = values
        return self

    def execute(self):
        if self.name == "idx_upcoming_dividend" and self.client.pending is None:
            return FakeResult([{"symbol": "ITMG.JK", "ex_date": "2026-11-11",
                                "dividend_amount": 1191.09}])
        if self.name == "idx_dividend":
            return FakeResult([{"symbol": "ITMG.JK", "date": "2026-11-11",
                                "dividend": 1286.83}])
        self.client.updates.append(self.client.pending)
        self.client.pending = None
        return FakeResult([])


class _SyncClient:
    def __init__(self):
        self.pending = None
        self.updates = []

    def from_(self, name):
        return _SyncTable(self, name)

    def table(self, name):
        return _SyncTable(self, name)


def test_sync_upcoming_copies_dividend_amount_only_when_it_differs():
    client = _SyncClient()
    assert sync_upcoming_dividends(client, log=lambda *_: None) == 1
    assert client.updates == [{"dividend_amount": 1286.83}]


def test_is_change_ignores_column_rounding_but_not_real_moves():
    from yield_helper import is_change

    # 0.1242015034 was stored as 0.124202 (column keeps 7 decimals): noise, not a change
    assert is_change(0.1242015034, 0.124202) is False
    assert is_change(0.0001996161, 0.000199616) is False
    # real moves still register, including on small yields
    assert is_change(0.1242015034, 1.24202) is True
    assert is_change(0.0521, 0.0416) is True
    assert is_change(0.02, None) is True


def test_fetch_all_refuses_unstable_pagination():
    from yield_helper import fetch_all

    with pytest.raises(ValueError, match="stable pagination"):
        fetch_all(_FAKE, "idx_ca_bonus", "symbol,old_ratio")
