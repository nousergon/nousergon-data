"""perf_tracker: window x comparison returns (alpha-engine-config-I12798, C11).

Every fixture here is SYNTHETIC: round-number NAVs and closes built in this
file. This repository is public; no account or vendor value appears in it.
"""

from __future__ import annotations

import io
import json
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise

import pytest
from krepis.trading_calendar import is_trading_day

from data.derived import perf_tracker as pt

NOW = datetime(2026, 10, 29, 6, 0, tzinfo=UTC)


def weekdays(start: date, n: int) -> list[date]:
    out, d = [], start
    while len(out) < n:
        if is_trading_day(d):
            out.append(d)
        d += timedelta(days=1)
    return out


def nav_csv(rows: list[tuple[date, float, float | None, float, str]], *, spy_pct: bool = True) -> str:
    """The eod_pnl export's columns this producer reads. ``spy_return_pct`` is
    derived from the synthetic closes, as the EOD reconcile persists it."""
    buf = io.StringIO()
    buf.write("date,portfolio_nav,spy_close,spy_dividend_per_share,spy_return_pct,nav_basis\n")
    prev = None
    for d, nav, spy, div, basis in sorted(rows):
        pct = "" if not spy_pct or prev is None or spy is None else (spy + div) / prev * 100 - 100
        buf.write(f"{d.isoformat()},{nav},{'' if spy is None else spy},{div},{pct},{basis}\n")
        prev = spy
    return buf.getvalue()


def ledger(days: list[date], *, port_step: float = 0.001, spy_step: float = 0.0005):
    """Synthetic ledger: NAV and SPY each grow by a fixed daily step."""
    rows, nav, spy = [], 1000.0, 100.0
    for i, d in enumerate(days):
        if i:
            nav *= 1 + port_step
            spy *= 1 + spy_step
        rows.append((d, round(nav, 6), round(spy, 6), 0.0, "settled_close"))
    return rows


def history(days: list[date], start: float = 50.0, step: float = 0.0002) -> dict[date, float]:
    out, px = {}, start
    for i, d in enumerate(days):
        if i:
            px *= 1 + step
        out[d] = px
    return out


def build(rows, *, flows=(), summary=None, spy_hist=None, qqq_hist=None, as_of=None, spy_pct=True):
    days = [r[0] for r in rows]
    return pt.build(
        pt.parse_nav_csv(nav_csv(rows, spy_pct=spy_pct)),
        list(flows),
        summary or {"entries_read": 0, "transfer_entries": 0},
        spy_hist if spy_hist is not None else history(days, 100.0, 0.0005),
        qqq_hist if qqq_hist is not None else history(days),
        now=NOW,
        as_of=as_of,
    )


def window(doc, wid):
    return next(w for w in doc["windows"] if w["id"] == wid)


SHORT = weekdays(date(2026, 3, 9), 40)       # ~8 weeks
LONG = weekdays(date(2025, 1, 2), 300)       # > 365 calendar days


# ── shape ────────────────────────────────────────────────────────────────────


def test_every_window_carries_every_comparison_with_a_declared_status():
    doc = build(ledger(SHORT))
    assert doc["schema_version"] == pt.SCHEMA_VERSION
    assert [w["id"] for w in doc["windows"]] == [w for w, _ in pt.WINDOWS]
    for w in doc["windows"]:
        assert set(w["cells"]) == set(pt.COMPARISONS)
        for cell in w["cells"].values():
            assert cell["status"] in pt.STATUSES
    assert sum(doc["status_counts"].values()) == len(pt.WINDOWS) * len(pt.COMPARISONS)
    assert doc["as_of"] == SHORT[-1].isoformat()
    assert doc["inception_date"] == SHORT[0].isoformat()
    assert doc["days_of_history"] == (SHORT[-1] - SHORT[0]).days
    assert doc["trading_days_of_history"] == len(SHORT) - 1


# ── YoY / LTM: the insufficient-history path ────────────────────────────────


def test_yoy_and_ltm_are_insufficient_under_365_days():
    doc = build(ledger(SHORT))
    for wid in ("yoy", "ltm"):
        w = window(doc, wid)
        assert w["base_date"] is None
        assert all(c["status"] == pt.STATUS_INSUFFICIENT for c in w["cells"].values())
        assert "of 365 days" in w["insufficient_reason"]
    for wid in ("day", "wtd", "mtd", "ytd", "inception"):
        assert all(
            c["status"] != pt.STATUS_INSUFFICIENT for c in window(doc, wid)["cells"].values()
        ), wid


def test_yoy_and_ltm_compute_once_a_year_exists():
    doc = build(ledger(LONG))
    assert doc["days_of_history"] >= 365
    ltm, yoy = window(doc, "ltm"), window(doc, "yoy")
    as_of = LONG[-1]
    assert ltm["end_date"] == as_of.isoformat()
    assert date.fromisoformat(ltm["base_date"]) <= as_of.replace(year=as_of.year - 1)
    # Prior-year same-to-date: from inception (2025-01-02, no row before Jan 1 2025).
    assert yoy["partial_from_inception"] is True
    assert yoy["base_date"] == LONG[0].isoformat()
    assert date.fromisoformat(yoy["end_date"]) <= as_of.replace(year=as_of.year - 1)
    expected = (1.001 ** ltm["trading_days"] - 1) * 100
    assert ltm["cells"]["absolute"]["return_pct"] == pytest.approx(expected, abs=1e-4)


# ── TWR: a deposit mid-window is not performance ────────────────────────────


def _with_deposit(days, deposit_index, amount):
    """Same 0.1%/day path, plus a deposit landing after the close of one day."""
    out, nav = [], 1000.0
    for i, (d, _, spy, div, basis) in enumerate(ledger(days)):
        if i:
            nav *= 1.001
        if i == deposit_index:
            nav += amount
        out.append((d, nav, spy, div, basis))
    return out


def test_a_journaled_deposit_mid_window_does_not_count_as_return(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    deposit_day, amount = SHORT[20], 500.0
    entry = {
        "source": pt.TRANSFER_SOURCE,
        "effective_date": deposit_day.isoformat(),
        "postings": [
            {"account": "assets:cash:USD", "amount": f"{amount:.2f}"},
            {"account": "equity:contributions", "amount": f"{-amount:.2f}"},
        ],
    }
    flows, summary = pt.flows_from_journal([entry])
    assert [(f.day, f.amount) for f in flows] == [(deposit_day, amount)]

    with_flow = build(_with_deposit(SHORT, 20, amount), flows=flows, summary=summary)
    clean = build(ledger(SHORT))
    got = window(with_flow, "inception")["cells"]["absolute"]
    want = window(clean, "inception")["cells"]["absolute"]
    assert got["return_pct"] == pytest.approx(want["return_pct"], abs=1e-6)
    assert got["status"] == pt.STATUS_OK
    assert got["reasons"] == []
    # Without the flow the same NAV path would read the deposit as performance.
    naive = build(_with_deposit(SHORT, 20, amount))
    assert window(naive, "inception")["cells"]["absolute"]["return_pct"] > got["return_pct"] + 10


def test_unjournaled_flows_mark_every_return_estimated():
    assert pt.FLOWS_JOURNALED_FROM is None  # the ledger has no transfer builder yet
    doc = build(ledger(SHORT))
    cell = window(doc, "mtd")["cells"]["absolute"]
    assert cell["status"] == pt.STATUS_ESTIMATED
    assert cell["reasons"] == [pt.REASON_FLOWS]
    assert cell["return_pct"] is not None


# ── benchmarks ──────────────────────────────────────────────────────────────


def test_spy_is_total_return_from_the_settled_leg(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = [(d, 1000.0, 100.0, 0.0, "settled_close") for d in SHORT[:5]]
    rows[3] = (rows[3][0], 1000.0, 100.0, 2.0, "settled_close")  # $2 ex-dividend, flat price
    doc = build(rows)
    vs_spy = window(doc, "inception")["cells"]["vs_spy"]
    assert vs_spy["benchmark_pct"] == pytest.approx(2.0, abs=1e-6)
    assert vs_spy["portfolio_pct"] == pytest.approx(0.0, abs=1e-6)
    assert vs_spy["excess_pct"] == pytest.approx(-2.0, abs=1e-6)
    assert vs_spy["status"] == pt.STATUS_OK


def test_a_row_without_the_persisted_spy_return_is_rebuilt_and_marked(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = [(d, 1000.0, 100.0, 0.0, "settled_close") for d in SHORT[:5]]
    rows[3] = (rows[3][0], 1000.0, 100.0, 2.0, "settled_close")
    cell = window(build(rows, spy_pct=False), "inception")["cells"]["vs_spy"]
    assert cell["benchmark_pct"] == pytest.approx(2.0, abs=1e-6)
    assert cell["status"] == pt.STATUS_ESTIMATED
    assert cell["reasons"] == [f"spy_return_pct_missing:{d.isoformat()}" for d in SHORT[1:5]]


def test_a_missing_settled_spy_close_falls_back_and_is_marked(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT[:10])
    d, nav, _, div, basis = rows[6]
    rows[6] = (d, nav, None, div, basis)
    doc = build(rows)
    cell = window(doc, "inception")["cells"]["vs_spy"]
    assert cell["status"] == pt.STATUS_ESTIMATED
    assert cell["reasons"] == [f"spy_settled_close_missing:{SHORT[6].isoformat()}"]
    assert cell["benchmark_pct"] is not None


def test_qqq_is_estimated_until_a_settled_series_exists(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    doc = build(ledger(SHORT))
    cell = window(doc, "inception")["cells"]["vs_qqq"]
    assert cell["status"] == pt.STATUS_ESTIMATED
    assert cell["reasons"] == [pt.REASON_QQQ_BASIS]
    assert cell["benchmark_pct"] == pytest.approx((1.0002 ** (len(SHORT) - 1) - 1) * 100, abs=1e-4)


def test_no_benchmark_input_is_estimated_with_a_null_value(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    doc = build(ledger(SHORT[:10]), qqq_hist={})
    cell = window(doc, "inception")["cells"]["vs_qqq"]
    assert cell["status"] == pt.STATUS_ESTIMATED
    assert cell["benchmark_pct"] is None and cell["excess_pct"] is None


# ── alpha ───────────────────────────────────────────────────────────────────


def test_beta_adjusted_alpha_needs_sixty_observations(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", date(2000, 1, 1))
    days = weekdays(date(2026, 1, 5), 90)
    spy_moves = [0.01 if i % 2 else -0.008 for i in range(len(days))]
    rows, nav, spy = [], 1000.0, 100.0
    for i, d in enumerate(days):
        if i:
            nav *= 1 + 2 * spy_moves[i]
            spy *= 1 + spy_moves[i]
        rows.append((d, nav, spy, 0.0, "settled_close"))
    doc = build(rows)
    alpha = window(doc, "inception")["cells"]["alpha"]
    assert alpha["beta"] == pytest.approx(2.0, abs=1e-6)
    assert alpha["beta_status"] == pt.STATUS_OK
    assert alpha["beta_observations"] == len(days) - 1
    assert alpha["excess_vs_spy_pct"] == window(doc, "inception")["cells"]["vs_spy"]["excess_pct"]
    short = window(doc, "mtd")["cells"]["alpha"]
    assert short["beta_observations"] < pt.MIN_BETA_OBSERVATIONS
    assert short["beta"] is None and short["beta_status"] == pt.STATUS_INSUFFICIENT


# ── window bases ────────────────────────────────────────────────────────────


def test_window_bases_on_a_calendar():
    days = weekdays(date(2026, 3, 9), 60)
    as_of = days[-1]  # a weekday
    doc = build(ledger(days))
    assert window(doc, "day")["base_date"] == days[-2].isoformat()
    monday = as_of - timedelta(days=as_of.weekday())
    assert date.fromisoformat(window(doc, "wtd")["base_date"]) < monday
    assert date.fromisoformat(window(doc, "mtd")["base_date"]) < as_of.replace(day=1)
    ytd = window(doc, "ytd")
    assert ytd["partial_from_inception"] is True and ytd["base_date"] == days[0].isoformat()
    assert window(doc, "inception")["trading_days"] == len(days) - 1


def test_a_basis_change_inside_a_window_is_reported():
    rows = ledger(SHORT[:10])
    rows = [(d, n, s, v, "ib_netliq" if i < 5 else "settled_close") for i, (d, n, s, v, _) in enumerate(rows)]
    doc = build(rows)
    assert window(doc, "inception")["nav_basis_changes"] == [
        {"date": SHORT[5].isoformat(), "from": "ib_netliq", "to": "settled_close"}
    ]
    assert window(doc, "day")["nav_basis_changes"] == []


def test_a_row_off_the_settled_basis_makes_its_window_estimated_with_a_dated_reason(monkeypatch):
    # Ground truth is IB shares + cash at Polygon settled closes (settled_close).
    # An ib_netliq or unrecorded row is a non-authoritative input: the number
    # is still published, the cell says estimated and names the dated span.
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT[:10])
    basis = ["", "", "ib_netliq", "ib_netliq", "ib_netliq"] + ["settled_close"] * 5
    rows = [(d, n, s, v, b) for (d, n, s, v, _), b in zip(rows, basis, strict=True)]
    doc = build(rows)
    inception = window(doc, "inception")["cells"]
    want = f"{pt.REASON_NAV_BASIS}:{SHORT[0].isoformat()}..{SHORT[4].isoformat()}"
    assert inception["absolute"]["status"] == pt.STATUS_ESTIMATED
    assert inception["absolute"]["reasons"] == [want]
    assert inception["absolute"]["return_pct"] is not None
    assert want in inception["vs_spy"]["reasons"] and want in inception["alpha"]["reasons"]
    # A window entirely on the settled basis stays clean.
    day = window(doc, "day")["cells"]["absolute"]
    assert day["status"] == pt.STATUS_OK and day["reasons"] == []


def test_an_off_basis_base_row_alone_marks_the_window(monkeypatch):
    # The base row is the first factor's denominator, so it counts.
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT[:10])
    rows = [(d, n, s, v, "ib_netliq" if i == 8 else b) for i, (d, n, s, v, b) in enumerate(rows)]
    cell = window(build(rows), "day")["cells"]["absolute"]
    assert cell["status"] == pt.STATUS_ESTIMATED
    assert cell["reasons"] == [f"{pt.REASON_NAV_BASIS}:{SHORT[8].isoformat()}"]


def test_a_missing_qqq_close_names_the_missing_day_not_the_next_session(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT[:10])
    qqq = history(SHORT[:10])
    del qqq[SHORT[4]]
    reasons = window(build(rows, qqq_hist=qqq), "inception")["cells"]["vs_qqq"]["reasons"]
    assert reasons == [pt.REASON_QQQ_BASIS, f"qqq_close_missing:{SHORT[4].isoformat()}"]


def _with_qqq_columns(csv_text: str, qqq: dict[date, tuple[float | None, float]]) -> str:
    """Append the executor's ``qqq_close`` / ``qqq_dividend_per_share``
    columns (alpha-engine-config-I13096) to a ``nav_csv`` export."""
    lines = csv_text.splitlines()
    out = [lines[0] + ",qqq_close,qqq_dividend_per_share"]
    for line in lines[1:]:
        close, div = qqq.get(date.fromisoformat(line.split(",", 1)[0]), (None, 0.0))
        out.append(f"{line},{'' if close is None else close},{div}")
    return "\n".join(out) + "\n"


def _build_with_qqq(rows, qqq, *, qqq_hist=None):
    days = [r[0] for r in rows]
    return pt.build(
        pt.parse_nav_csv(_with_qqq_columns(nav_csv(rows), qqq)),
        [],
        {"entries_read": 0, "transfer_entries": 0},
        history(days, 100.0, 0.0005),
        qqq_hist if qqq_hist is not None else history(days),
        now=NOW,
    )


def test_settled_qqq_rows_clear_the_basis_reason(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = [(d, 1000.0, 100.0, 0.0, "settled_close") for d in SHORT[:5]]
    qqq = {d: (500.0, 0.0) for d in SHORT[:5]}
    qqq[SHORT[3]] = (500.0, 5.0)  # $5 ex-dividend, flat price: +1% total return
    doc = _build_with_qqq(rows, qqq, qqq_hist={})  # the yfinance history is NOT read
    cell = window(doc, "inception")["cells"]["vs_qqq"]
    assert cell["status"] == pt.STATUS_OK
    assert cell["reasons"] == []
    assert cell["benchmark_pct"] == pytest.approx(1.0, abs=1e-6)
    assert doc["inputs"]["qqq"]["settled_series"] == f"{pt.NAV_KEY} qqq_close"


def test_rows_before_the_qqq_columns_keep_the_basis_reason_for_their_windows(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT[:10])
    qqq = {d: (500.0 + i, 0.0) for i, d in enumerate(SHORT[:10]) if i >= 8}
    doc = _build_with_qqq(rows, qqq)
    assert window(doc, "inception")["cells"]["vs_qqq"]["reasons"] == [pt.REASON_QQQ_BASIS]
    day = window(doc, "day")["cells"]["vs_qqq"]
    assert day["reasons"] == [] and day["status"] == pt.STATUS_OK
    assert day["benchmark_pct"] == pytest.approx((509.0 / 508.0 - 1) * 100, abs=1e-4)


def test_one_row_is_insufficient_everywhere():
    doc = build(ledger(SHORT[:1]))
    assert doc["status_counts"][pt.STATUS_INSUFFICIENT] == len(pt.WINDOWS) * len(pt.COMPARISONS)


def test_as_of_cuts_the_ledger():
    doc = build(ledger(SHORT), as_of=SHORT[9])
    assert doc["as_of"] == SHORT[9].isoformat()
    assert window(doc, "inception")["trading_days"] == 9


# ── determinism, parsing, publish ───────────────────────────────────────────


def test_same_inputs_give_the_same_bytes_whatever_the_row_order():
    rows = ledger(SHORT)
    spy, qqq = history(SHORT, 100.0, 0.0005), history(SHORT)
    a = pt.encode(build(rows, spy_hist=spy, qqq_hist=qqq))
    b = pt.encode(build(list(reversed(rows)), spy_hist=spy, qqq_hist=qqq))
    assert a == b


def test_parse_skips_unusable_rows_and_refuses_an_empty_ledger():
    text = nav_csv(ledger(SHORT[:3])) + "not-a-date,1,1,0,x,0\n2026-12-01,,1,0,x,0\n"
    assert [r.day for r in pt.parse_nav_csv(text)] == SHORT[:3]
    with pytest.raises(pt.PerfInputError):
        pt.parse_nav_csv("date,portfolio_nav\n2026-01-02,0\n")
    with pytest.raises(pt.PerfInputError):
        pt.parse_nav_csv("date,nav\n")


def test_journal_summary_names_the_anchor_and_ignores_corrections():
    flows, summary = pt.flows_from_journal([
        {"source": "daily_auto_correct", "effective_date": "2026-10-20", "postings": []},
        {"source": "opening_balance", "effective_date": "2026-10-23", "postings": []},
    ])
    assert flows == []
    assert summary["entries_read"] == 2 and summary["transfer_entries"] == 0
    assert summary["ledger_anchor_date"] == "2026-10-23"
    assert summary["journaled_from"] is None


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.puts: list[str] = []

    def get_object(self, Bucket, Key):  # noqa: N803 — boto3's names
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType):  # noqa: N803
        self.puts.append(Key)
        self.objects[Key] = Body

    def get_paginator(self, _name):
        objects = self.objects

        class _P:
            def paginate(self, Bucket, Prefix):  # noqa: N803
                yield {"Contents": [{"Key": k} for k in sorted(objects) if k.startswith(Prefix)]}

        return _P()


def test_load_publish_writes_only_its_own_prefix_dated_first():
    rows = ledger(SHORT)
    closes = {"closes": [[d.isoformat(), 100.0 + i] for i, d in enumerate(SHORT)]}
    s3 = FakeS3({
        pt.NAV_KEY: nav_csv(rows).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="SPY"): json.dumps(closes).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="QQQ"): json.dumps(closes).encode(),
        f"{pt.JOURNAL_PREFIX}2026-04-01/je_x.json": json.dumps(
            {"source": "daily_auto_correct", "effective_date": "2026-04-01", "postings": []}
        ).encode(),
    })
    doc = pt.load_and_build(s3, "bucket", now=NOW)
    assert doc["inputs"]["flows"]["entries_read"] == 1
    keys = pt.publish(s3, "bucket", doc)
    assert keys == s3.puts == [f"ops/perf/dated/{SHORT[-1].isoformat()}.json", "ops/perf/latest.json"]
    assert all(k.startswith(pt.OUTPUT_PREFIX) for k in s3.puts)
    assert json.loads(s3.objects[pt.LATEST_KEY]) == json.loads(s3.objects[keys[0]])


# ── S1: calendar gaps and the backfill ──────────────────────────────────────


def test_a_missing_trading_day_and_a_closed_day_row_are_marked(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT[:10])
    gone = rows.pop(4)[0]                       # a trading day with no NAV row
    saturday = SHORT[6] - timedelta(days=SHORT[6].weekday() + 2)  # inside the span
    rows.append((saturday, rows[-1][1], rows[-1][2], 0.0, "settled_close"))
    doc = build(sorted(rows), spy_hist=history(SHORT[:10], 100.0, 0.0005))
    reasons = window(doc, "inception")["cells"]["absolute"]["reasons"]
    assert f"{pt.REASON_NAV_ROW_MISSING}:{gone.isoformat()}" in reasons
    assert f"{pt.REASON_NAV_ROW_CLOSED_DAY}:{saturday.isoformat()}" in reasons
    assert window(doc, "inception")["cells"]["absolute"]["status"] == pt.STATUS_ESTIMATED
    # A window that does not span either gap stays clean.
    day = window(doc, "day")["cells"]["absolute"]
    assert day["status"] == pt.STATUS_OK and day["reasons"] == []


def test_no_calendar_inference_outside_the_close_history_span(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT[:10])
    doc = build(rows, spy_hist=history(SHORT[:5], 100.0, 0.0005))
    reasons = window(doc, "inception")["cells"]["absolute"]["reasons"]
    assert not [r for r in reasons if r.startswith("nav_row_")]


def test_backfill_writes_one_dated_document_per_row_and_never_latest():
    rows = ledger(SHORT)
    closes = {"closes": [[d.isoformat(), 100.0 + i] for i, d in enumerate(SHORT)]}
    s3 = FakeS3({
        pt.NAV_KEY: nav_csv(rows).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="SPY"): json.dumps(closes).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="QQQ"): json.dumps(closes).encode(),
    })
    docs = pt.load_and_backfill(s3, "bucket", now=NOW)
    assert [d["as_of"] for d in docs] == [d.isoformat() for d in SHORT[1:]]
    assert all(d["backfill"] == {"recomputed_from_inputs_as_of": SHORT[-1].isoformat()} for d in docs)
    # The last backfilled document is the daily one plus the backfill marker.
    daily = pt.load_and_build(s3, "bucket", now=NOW)
    assert {k: v for k, v in docs[-1].items() if k != "backfill"} == daily
    for doc in docs:
        pt.publish(s3, "bucket", doc, include_latest=False)
    assert pt.LATEST_KEY not in s3.puts
    assert s3.puts == [f"ops/perf/dated/{d.isoformat()}.json" for d in SHORT[1:]]


def test_workflow_passes_the_store_uri_host_segment_as_the_bucket():
    """The first dispatch (run 40997750814) failed with `--bucket alpha-engine-research/data_collection`:
    DATA_STORE_URI carries a path, and `${STORE_URI#s3://}` kept it. Run each producer
    step's own shell with `python` stubbed and a pathed URI, and read the --bucket it passes."""
    import pathlib
    import subprocess

    import yaml

    wf = yaml.safe_load((pathlib.Path(__file__).resolve().parent.parent / ".github/workflows/perf-tracker.yml").read_text())
    steps = [s for job in wf["jobs"].values() for s in job.get("steps", []) if "data.derived.perf_" in s.get("run", "")]
    assert len(steps) == 3
    for step in steps:
        out = subprocess.run(
            ["bash", "-c", 'python() { printf "%s\\n" "$@"; }\n' + step["run"]],
            env={"STORE_URI": "s3://alpha-engine-research/data_collection", "PATH": "/usr/bin:/bin"},
            capture_output=True, text=True, check=True,
        ).stdout.splitlines()
        assert out[out.index("--bucket") + 1] == "alpha-engine-research", step["name"]


# ── risk block (alpha-engine-config-I12784) ──────────────────────────────────


def test_risk_metrics_on_known_daily_returns():
    port = [0.01, -0.02, 0.03, -0.01] * 20          # 80 observations
    spy = [0.005, -0.01, 0.01, 0.0] * 20
    r = pt.risk_metrics(port, spy, ())
    assert r["status"] == r["annualised_status"] == "ok" and r["reasons"] == []
    mean = sum(port) / len(port)
    sd = (sum((x - mean) ** 2 for x in port) / (len(port) - 1)) ** 0.5
    assert r["volatility_ann_pct"] == round(sd * 252 ** 0.5 * 100, 4)
    assert r["sharpe"] == round(mean * 252 / (sd * 252 ** 0.5), 4)
    down = (sum(min(x, 0) ** 2 for x in port) / len(port)) ** 0.5 * 252 ** 0.5
    assert r["sortino"] == round(mean * 252 / down, 4)
    assert r["up_days_pct"] == 50.0
    assert r["days_beating_spy_pct"] == 50.0
    assert r["tracking_error_ann_pct"] is not None and r["information_ratio"] is not None
    assert r["turnover"] is None
    # Deepest fall below the running peak, against a direct walk of the wealth index.
    w = pk = 1.0
    worst = 0.0
    for x in port:
        w *= 1 + x
        pk = max(pk, w)
        worst = min(worst, w / pk - 1)
    assert r["max_drawdown_pct"] == round(worst * 100, 4)


def test_annualised_risk_needs_sixty_observations_but_drawdown_does_not():
    r = pt.risk_metrics([0.01, -0.02, 0.005], [0.0, 0.0, 0.0], ())
    assert r["annualised_status"] == "insufficient_history"
    assert r["volatility_ann_pct"] is r["sharpe"] is r["tracking_error_ann_pct"] is None
    assert r["max_drawdown_pct"] == -2.0
    assert r["status"] == "ok"


def test_risk_inherits_estimate_reasons_and_flags_an_unaligned_spy_leg():
    r = pt.risk_metrics([0.01] * 70, None, ("external_flows_not_journaled",))
    assert r["status"] == r["annualised_status"] == "estimated"
    assert r["reasons"] == ["external_flows_not_journaled", "spy_daily_not_aligned"]
    assert r["volatility_ann_pct"] == 0.0 and r["sharpe"] is None   # zero vol: no ratio
    assert r["tracking_error_ann_pct"] is None and r["days_beating_spy_pct"] is None
    assert r["max_drawdown_pct"] == 0.0


def test_every_window_carries_a_risk_block_and_the_underwater_series(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", date(2000, 1, 1))
    rows = ledger(LONG)
    rows[150] = (rows[150][0], rows[150][1] * 0.9, *rows[150][2:])   # one bad day
    doc = build(rows)
    for w in doc["windows"]:
        assert set(w["risk"]) >= {"status", "annualised_status", "volatility_ann_pct",
                                  "max_drawdown_pct", "information_ratio"}
    inc = window(doc, "inception")
    assert inc["risk"]["observations"] == len(LONG) - 1
    assert inc["risk"]["annualised_status"] == "ok"
    uw = doc["underwater_pct"]
    assert list(uw) == [d.isoformat() for d in LONG]
    assert uw[LONG[0].isoformat()] == 0.0 and max(uw.values()) == 0.0
    assert min(uw.values()) == inc["risk"]["max_drawdown_pct"] < 0
    assert window(doc, "day")["risk"]["annualised_status"] == "insufficient_history"


def test_an_insufficient_window_has_an_insufficient_risk_block():
    doc = build(ledger(SHORT))
    yoy = window(doc, "yoy")["risk"]
    assert yoy["status"] == "insufficient_history" and yoy["observations"] == 0


# ── Brian 2026-11-03: Nasdaq Composite, Russell 2000 and the personal portfolio ──


def personal_rows(days: list[date], step: float = 0.0008, *, estimated_at: date | None = None):
    return [
        pt.PersonalRow(a, b, step, b == estimated_at)
        for a, b in pairwise(days)
    ]


def build_full(rows, *, extra=None, personal=None, as_of=None):
    days = [r[0] for r in rows]
    return pt.build(
        pt.parse_nav_csv(nav_csv(rows)),
        [],
        {"entries_read": 0, "transfer_entries": 0},
        history(days, 100.0, 0.0005),
        history(days),
        now=NOW,
        as_of=as_of,
        extra_histories=extra,
        personal=personal,
    )


def test_every_window_carries_the_four_indexes_and_the_personal_cell():
    doc = build_full(ledger(SHORT))
    for w in doc["windows"]:
        assert {"vs_spy", "vs_qqq", "vs_oneq", "vs_iwm", "vs_personal"} <= set(w["cells"])
    assert set(doc["benchmark_labels"]) == {"vs_spy", "vs_qqq", "vs_oneq", "vs_iwm", "vs_personal"}


def test_close_history_benchmarks_chain_and_are_marked_not_settled():
    oneq = history(SHORT, 40.0, 0.0003)
    iwm = history(SHORT, 200.0, -0.0001)
    doc = build_full(ledger(SHORT), extra={"ONEQ": oneq, "IWM": iwm})
    inc = window(doc, "inception")["cells"]
    assert inc["vs_oneq"]["benchmark_pct"] == pytest.approx(((1.0003) ** 39 - 1) * 100, abs=1e-3)
    assert inc["vs_iwm"]["benchmark_pct"] == pytest.approx(((0.9999) ** 39 - 1) * 100, abs=1e-3)
    assert "oneq_not_polygon_settled" in inc["vs_oneq"]["reasons"]
    assert inc["vs_iwm"]["excess_pct"] == pytest.approx(
        inc["absolute"]["return_pct"] - inc["vs_iwm"]["benchmark_pct"], abs=1e-3
    )
    assert doc["inputs"]["oneq"]["readable"] is True


def test_an_unreadable_index_history_is_null_and_named_never_zero():
    doc = build_full(ledger(SHORT), extra={"ONEQ": None})
    cell = window(doc, "inception")["cells"]["vs_oneq"]
    assert cell["benchmark_pct"] is None and cell["excess_pct"] is None
    assert "oneq_close_history_unreadable" in cell["reasons"]
    # The other cells are untouched.
    assert window(doc, "inception")["cells"]["vs_spy"]["benchmark_pct"] is not None


def test_personal_portfolio_chains_over_the_window_dates():
    doc = build_full(ledger(SHORT), personal=personal_rows(SHORT))
    inc = window(doc, "inception")["cells"]["vs_personal"]
    assert inc["benchmark_pct"] == pytest.approx(((1.0008) ** 39 - 1) * 100, abs=1e-3)
    assert inc["excess_pct"] == pytest.approx(
        window(doc, "inception")["cells"]["absolute"]["return_pct"] - inc["benchmark_pct"], abs=1e-3
    )
    assert not [r for r in inc["reasons"] if r.startswith("personal_")]
    day = window(doc, "day")["cells"]["vs_personal"]
    assert day["benchmark_pct"] == pytest.approx(0.08, abs=1e-6)
    assert doc["inputs"]["personal"]["rows"] == 39


def test_personal_unavailable_or_starting_late_is_null_and_named():
    doc = build_full(ledger(SHORT))
    cell = window(doc, "inception")["cells"]["vs_personal"]
    assert cell["benchmark_pct"] is None and pt.REASON_PERSONAL_UNAVAILABLE in cell["reasons"]
    late = build_full(ledger(SHORT), personal=personal_rows(SHORT[10:]))
    inc = window(late, "inception")["cells"]["vs_personal"]
    assert inc["benchmark_pct"] is None
    assert f"personal_series_starts:{SHORT[10].isoformat()}" in inc["reasons"]
    # A window inside the personal series' span still computes.
    assert window(late, "day")["cells"]["vs_personal"]["benchmark_pct"] is not None


def test_personal_gap_late_end_and_estimated_rows_mark_the_cell():
    rows = personal_rows(SHORT[:30], estimated_at=SHORT[5])
    del rows[10]                                  # a gap
    doc = build_full(ledger(SHORT), personal=rows)
    reasons = window(doc, "inception")["cells"]["vs_personal"]["reasons"]
    assert f"personal_series_gap:{SHORT[11].isoformat()}" in reasons
    assert f"personal_series_ends:{SHORT[29].isoformat()}" in reasons
    assert f"personal_nav_estimated:{SHORT[5].isoformat()}" in reasons
    assert window(doc, "inception")["cells"]["vs_personal"]["status"] == pt.STATUS_ESTIMATED


def test_parse_personal_returns_refuses_an_unknown_schema_and_skips_bad_rows():
    with pytest.raises(pt.PerfInputError):
        pt.parse_personal_returns({"schema_version": "v0", "returns": []})
    parsed = pt.parse_personal_returns({
        "schema_version": pt.PERSONAL_SCHEMA_VERSION,
        "returns": [
            {"start": "2026-03-09", "end": "2026-03-10", "return": 0.01},
            {"start": "2026-03-10", "end": "2026-03-11", "return": "nan"},
            {"start": "2026-03-11", "end": "2026-03-11", "return": 0.01},
            {"start": "2026-03-11", "end": "2026-03-12", "return": -0.02, "estimated": True},
        ],
    })
    assert [(r.end.isoformat(), r.estimated) for r in parsed] == [("2026-03-10", False), ("2026-03-12", True)]


def test_load_reads_the_optional_inputs_and_survives_their_absence():
    rows = ledger(SHORT)
    closes = {"closes": [[d.isoformat(), 100.0 + i] for i, d in enumerate(SHORT)]}
    base = {
        pt.NAV_KEY: nav_csv(rows).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="SPY"): json.dumps(closes).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="QQQ"): json.dumps(closes).encode(),
    }
    bare = pt.load_and_build(FakeS3(base), "bucket", now=NOW)
    inc = window(bare, "inception")["cells"]
    assert inc["vs_iwm"]["benchmark_pct"] is None and inc["vs_personal"]["benchmark_pct"] is None
    personal = {
        "schema_version": pt.PERSONAL_SCHEMA_VERSION,
        "returns": [{"start": a.isoformat(), "end": b.isoformat(), "return": 0.001}
                    for a, b in pairwise(SHORT)],
    }
    full = pt.load_and_build(FakeS3({
        **base,
        pt.CLOSE_HISTORY_KEY.format(symbol="ONEQ"): json.dumps(closes).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="IWM"): json.dumps(closes).encode(),
        pt.PERSONAL_KEY: json.dumps(personal).encode(),
    }), "bucket", now=NOW)
    inc = window(full, "inception")["cells"]
    assert inc["vs_iwm"]["benchmark_pct"] is not None
    assert inc["vs_personal"]["benchmark_pct"] == pytest.approx((1.001 ** 39 - 1) * 100, abs=1e-3)


def test_a_structurally_wrong_optional_input_is_unavailable_not_fatal():
    # codex 385d8cccc8e6d68a: a list where an object belongs aborted the publish.
    rows = ledger(SHORT)
    closes = {"closes": [[d.isoformat(), 100.0 + i] for i, d in enumerate(SHORT)]}
    doc = pt.load_and_build(FakeS3({
        pt.NAV_KEY: nav_csv(rows).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="SPY"): json.dumps(closes).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="QQQ"): json.dumps(closes).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="IWM"): json.dumps([1, 2]).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="ONEQ"): json.dumps({"closes": 5}).encode(),
        pt.PERSONAL_KEY: json.dumps(["not", "an", "object"]).encode(),
    }), "bucket", now=NOW)
    inc = window(doc, "inception")["cells"]
    assert inc["vs_iwm"]["benchmark_pct"] is None and inc["vs_personal"]["benchmark_pct"] is None


def test_a_constant_series_has_zero_stdev_and_no_ratio():
    # codex 885d390ad694c9c1: rounding left 1.7e-18 and a ~1e16 Sharpe.
    assert pt._stdev([0.0029] * 252) == 0.0  # the old sum-based mean left 4.3e-19
    assert pt._ratio(0.0029, pt._stdev([0.0029] * 252)) is None

def test_a_dividend_on_a_day_with_no_nav_carries_to_the_next_row():
    # codex f454f5ba2e5f7f52: QQQ $500 -> $5 ex-div on a NAV-less day -> $495
    # read -1% instead of 0%.
    text = (
        "date,portfolio_nav,spy_close,spy_dividend_per_share,spy_return_pct,nav_basis,"
        "qqq_close,qqq_dividend_per_share\n"
        "2026-10-01,1000,100,0,,settled_close,500,0\n"
        "2026-10-02,,100,0,,settled_close,497,5\n"
        "2026-10-05,1000,100,0,,settled_close,495,0\n"
    )
    rows = pt.parse_nav_csv(text)
    assert [r.day.isoformat() for r in rows] == ["2026-10-01", "2026-10-05"]
    last = rows[-1]
    assert last.qqq_dividend == 5.0
    assert (last.qqq_close + last.qqq_dividend) / rows[0].qqq_close == pytest.approx(1.0)


# ── growth since inception (alpha-engine-config-I12798): the console's overlay ──


def test_growth_series_end_on_the_inception_cells_and_start_at_zero():
    oneq = history(SHORT, 40.0, 0.0003)
    iwm = history(SHORT, 200.0, -0.0001)
    doc = build_full(ledger(SHORT), extra={"ONEQ": oneq, "IWM": iwm})
    g = doc["growth_pct"]
    assert set(g) == {"portfolio", "spy", "qqq", "oneq", "iwm"}
    cells = window(doc, "inception")["cells"]
    last = SHORT[-1].isoformat()
    for name in g:
        assert list(g[name]) == [d.isoformat() for d in SHORT]
        assert g[name][SHORT[0].isoformat()] == 0.0
    assert g["portfolio"][last] == cells["absolute"]["return_pct"]
    assert g["spy"][last] == cells["vs_spy"]["benchmark_pct"]
    assert g["qqq"][last] == cells["vs_qqq"]["benchmark_pct"]
    assert g["oneq"][last] == cells["vs_oneq"]["benchmark_pct"]
    assert g["iwm"][last] == cells["vs_iwm"]["benchmark_pct"]
    # Compounded, not summed: the tenth row of a +0.1%/day portfolio.
    assert g["portfolio"][SHORT[10].isoformat()] == pytest.approx((1.001 ** 10 - 1) * 100, abs=1e-4)
    assert "oneq_not_polygon_settled" in doc["growth_reasons"]["oneq"]
    assert doc["growth_reasons"]["portfolio"] == cells["absolute"]["reasons"]
    assert "growth_pct" in doc["definitions"]


def test_a_deposit_is_not_growth(monkeypatch):
    monkeypatch.setattr(pt, "FLOWS_JOURNALED_FROM", SHORT[0])
    rows = ledger(SHORT, port_step=0.0)
    mid = 20
    rows = [(d, nav + (500.0 if i >= mid else 0.0), *rest) for i, (d, nav, *rest) in enumerate(rows)]
    doc = build(rows, flows=[pt.Flow(SHORT[mid], 500.0)],
                summary={"entries_read": 1, "transfer_entries": 1})
    assert set(doc["growth_pct"]["portfolio"].values()) == {0.0}


def test_an_unmeasured_interval_nulls_the_series_from_there_and_an_unreadable_one_entirely():
    days = SHORT
    # Ten weekdays with no QQQ close: longer than the close lookback, so the
    # interval into days[15] cannot be measured from any close.
    qqq = {d: v for d, v in history(days).items() if not days[5] < d <= days[15]}
    g = build(ledger(days), qqq_hist=qqq)["growth_pct"]["qqq"]
    assert g[days[0].isoformat()] == 0.0
    assert all(g[d.isoformat()] is not None for d in days[:6])
    first_hole = next(d for d in days if g[d.isoformat()] is None)
    assert days[5] < first_hole <= days[15]
    # Never bridged: once the chain has a hole, every later point is null.
    assert all(g[d.isoformat()] is None for d in days if d >= first_hole)
    doc = build_full(ledger(days), extra={"ONEQ": None})
    assert all(v is None for v in doc["growth_pct"]["oneq"].values())
    assert doc["growth_reasons"]["oneq"] == ["oneq_close_history_unreadable"]


def test_growth_follows_as_of():
    doc = build(ledger(SHORT), as_of=SHORT[9])
    assert list(doc["growth_pct"]["portfolio"]) == [d.isoformat() for d in SHORT[:10]]


# ── alpha-engine-config-I12806: the v2 ledger proves flow-free intervals ───


V2_DAYS = weekdays(date(2026, 11, 2), 4)  # Mon..Thu; base of WTD is the prior Friday
V2_ALL = weekdays(date(2026, 10, 26), 9)  # Mon 10-26 .. Thu 11-05
SHARES = {"AAA": 10, "BBB": 5}


def v2_nav_csv(days, *, cash_cents=None, shares=None):
    """The eod_pnl columns plus the IB cash and the positions snapshot."""
    buf = io.StringIO()
    buf.write("date,portfolio_nav,spy_close,spy_dividend_per_share,spy_return_pct,nav_basis,"
              "total_cash,positions_snapshot\n")
    nav, spy, prev = 1000.0, 100.0, None
    for i, d in enumerate(days):
        if i:
            nav *= 1.001
            spy *= 1.0005
        pct = "" if prev is None else spy / prev * 100 - 100
        cash = (cash_cents or {}).get(d, 50_000_00)
        snap = json.dumps({t: {"shares": q, "market_value": 1.0}
                           for t, q in (shares or {}).get(d, SHARES).items()})
        snap = '"' + snap.replace('"', '""') + '"'
        buf.write(f"{d.isoformat()},{nav},{spy},0.0,{pct},settled_close,{cash / 100:.2f},{snap}\n")
        prev = spy
    return buf.getvalue()


def recon(day, *, cash=50_000_00, ledger_cash=None, positions=None, ties=True, breaks=(),
          missing=(), schema="ledger_reconciliation.v1"):
    pos = dict(SHARES if positions is None else positions)
    return {
        "schema_version": schema,
        "trading_day": day.isoformat(),
        "broker_cash_cents": cash,
        "ledger_cash_cents": cash if ledger_cash is None else ledger_cash,
        "broker_positions": pos,
        "ledger_positions": dict(pos),
        "breaks": list(breaks),
        "checks": {"roll_forward": {"ties": ties}, "completeness": {"missing": list(missing)}},
    }


def journal(day, kinds=("fill", "commission", "interest_accrual", "cash_rounding")):
    return {"schema_version": "ledger_journal.v1", "trading_day": day.isoformat(),
            "entries": [{"kind": k} for k in kinds]}


def v2_build(csv_text, ledger_days, days):
    return pt.build(
        pt.parse_nav_csv(csv_text), [], {"entries_read": 0, "transfer_entries": 0},
        history(days, 100.0, 0.0005), history(days), now=NOW, ledger_days=ledger_days,
    )


def clean_ledger(days):
    return {d: pt.parse_v2_ledger_day(d, recon(d), journal(d)) for d in days}


def test_nav_parse_reads_ib_cash_in_exact_cents_and_the_share_counts():
    row = pt.parse_nav_csv(v2_nav_csv(V2_ALL[:2], cash_cents={V2_ALL[1]: 496_823_06}))[1]
    assert row.cash_cents == 496_823_06
    assert dict(row.shares) == SHARES


def test_a_v2_ledger_proven_interval_drops_the_flows_reason_and_only_there():
    # Ledger records from Mon 11-02 on: the Day window (Wed->Thu) is proven,
    # WTD's first interval (Fri 10-30 -> Mon 11-02) has no base record.
    doc = v2_build(v2_nav_csv(V2_ALL), clean_ledger(V2_DAYS), V2_ALL)
    day = window(doc, "day")
    assert day["cells"]["absolute"]["status"] == pt.STATUS_OK
    assert day["cells"]["absolute"]["reasons"] == []
    assert day["cells"]["vs_spy"]["status"] == pt.STATUS_OK
    wtd = window(doc, "wtd")["cells"]["absolute"]
    assert wtd["status"] == pt.STATUS_ESTIMATED
    assert wtd["reasons"] == [pt.REASON_FLOWS]
    assert doc["inputs"]["flows"]["v2_ledger"]["flow_free_intervals"] == 3
    assert doc["inputs"]["flows"]["v2_ledger"]["days_read"] == 4


def _day_cell(ledger_days, csv_text=None):
    doc = v2_build(csv_text or v2_nav_csv(V2_ALL), ledger_days, V2_ALL)
    return window(doc, "day")["cells"]["absolute"]


@pytest.mark.parametrize("bad", [
    {"breaks": [{"class": "cash_gap"}]},
    {"ties": False},
    {"missing": ["2026-11-04"]},
    {"ledger_cash": 50_000_01},
    {"schema": "ledger_reconciliation.v2"},
])
def test_an_unclean_end_record_keeps_the_interval_estimated(bad):
    led = clean_ledger(V2_DAYS)
    end = V2_DAYS[-1]
    led[end] = pt.parse_v2_ledger_day(end, recon(end, **bad), journal(end))
    cell = _day_cell(led)
    assert cell["status"] == pt.STATUS_ESTIMATED
    assert pt.REASON_FLOWS in cell["reasons"]


@pytest.mark.parametrize("kind", [
    "opening_balance", "declared_cash_flow", "cash_gap", "position_gap", "adjustment", "split",
    "a_kind_added_later",
])
def test_a_journal_kind_that_can_carry_or_hide_a_flow_keeps_the_interval_estimated(kind):
    led = clean_ledger(V2_DAYS)
    end = V2_DAYS[-1]
    led[end] = pt.parse_v2_ledger_day(end, recon(end), journal(end, ("fill", kind)))
    assert _day_cell(led)["status"] == pt.STATUS_ESTIMATED


def test_an_unreadable_journal_or_a_missing_base_record_keeps_it_estimated():
    led = clean_ledger(V2_DAYS)
    end = V2_DAYS[-1]
    led[end] = pt.parse_v2_ledger_day(end, recon(end), None)
    assert _day_cell(led)["status"] == pt.STATUS_ESTIMATED
    led = clean_ledger(V2_DAYS)
    del led[V2_DAYS[-2]]
    assert _day_cell(led)["status"] == pt.STATUS_ESTIMATED
    assert pt.parse_v2_ledger_day(end, {"schema_version": "ledger_reconciliation.v1"}, None) is None


def test_the_nav_row_must_carry_ibs_cash_and_shares_to_the_cent():
    end = V2_DAYS[-1]
    off_cash = v2_nav_csv(V2_ALL, cash_cents={end: 50_000_01})
    assert _day_cell(clean_ledger(V2_DAYS), off_cash)["status"] == pt.STATUS_ESTIMATED
    off_base = v2_nav_csv(V2_ALL, cash_cents={V2_DAYS[-2]: 49_999_99})
    assert _day_cell(clean_ledger(V2_DAYS), off_base)["status"] == pt.STATUS_ESTIMATED
    off_shares = v2_nav_csv(V2_ALL, shares={end: {"AAA": 10, "BBB": 6}})
    assert _day_cell(clean_ledger(V2_DAYS), off_shares)["status"] == pt.STATUS_ESTIMATED


def test_without_ledger_days_every_cell_keeps_the_flows_reason():
    doc = v2_build(v2_nav_csv(V2_ALL), None, V2_ALL)
    assert window(doc, "day")["cells"]["absolute"]["reasons"] == [pt.REASON_FLOWS]
    assert doc["inputs"]["flows"]["v2_ledger"]["days_read"] == 0


def test_load_reads_the_v2_records_and_survives_their_absence(monkeypatch):
    monkeypatch.setattr(pt, "V2_LEDGER_FIRST_DAY", V2_DAYS[0])
    closes = {"closes": [[d.isoformat(), 100.0 + i] for i, d in enumerate(V2_ALL)]}
    base = {
        pt.NAV_KEY: v2_nav_csv(V2_ALL).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="SPY"): json.dumps(closes).encode(),
        pt.CLOSE_HISTORY_KEY.format(symbol="QQQ"): json.dumps(closes).encode(),
    }
    v2 = {}
    for d in V2_DAYS:
        kw = {"tenant": pt.V2_LEDGER_TENANT, "day": d.isoformat()}
        v2[pt.V2_RECONCILIATION_KEY.format(**kw)] = json.dumps(recon(d)).encode()
        v2[pt.V2_JOURNAL_KEY.format(**kw)] = json.dumps(journal(d)).encode()
    doc = pt.load_and_build(FakeS3({**base, **v2}), "bucket", now=NOW)
    assert window(doc, "day")["cells"]["absolute"]["status"] == pt.STATUS_OK
    assert doc["inputs"]["flows"]["v2_ledger"]["days_read"] == len(V2_DAYS)
    bare = pt.load_and_build(FakeS3(base), "bucket", now=NOW)
    assert window(bare, "day")["cells"]["absolute"]["reasons"] == [pt.REASON_FLOWS]


def test_close_history_mapping_row_is_skipped_not_raised():
    # codex 385d8cccc8e6d68a residual: a mapping where a [date, close] pair
    # belongs raised KeyError past the optional-input guard.
    doc = {"closes": [{"date": "2026-01-02"}, ["2026-01-05", 101.5]]}
    assert pt.parse_close_history(doc) == {date(2026, 1, 5): 101.5}
