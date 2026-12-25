"""Metron market-data producer — EOD closes + FX for Metron's held + watchlist universe.

`alpha-engine-data` is the single market-data ground truth for the whole Nous Ergon
system. Metron publishes its held-ticker universe to
``s3://<bucket>/metron/holdings_universe.json`` (yf_symbols + the non-USD currencies it
holds) and its watchlist-only-ticker universe (tracked but never bought,
metron-ops#42/#121) to ``s3://<bucket>/metron/watchlist_universe.json`` (metron-ops#132)
— ``load_metron_universe()`` reads and UNIONS both, so every producer below (and every
Metron per-ticker consumer: fundamentals/technicals/analyst/sentiment/tearsheet) treats a
watched-but-not-held ticker identically to a held one. This producer writes two artifacts
the Metron app consumes — so Metron makes NO direct market-data API calls of its own:

    market_data/eod_closes/{date}.json   + market_data/eod_closes/latest.json
    market_data/fx/{date}.json           + market_data/fx/latest.json
    market_data/fundamentals/latest.json   (daily — tearsheet multiples/ratios)
    market_data/intraday/latest.json       (every 5 min while NYSE open AND Metron in use)

Closes cover the held+watchlist union — including foreign listings (``1299.HK``,
``RMS.PA``), OTC (``GTBIF``), and funds (``FNILX``) that the ~903-name SP1500 constituent
cache refuses. FX covers the held+watchlist non-USD currencies (``{CCY}USD=X``).

Artifact schemas (versioned — Metron's consumer pins on ``schema_version``):

    closes: {schema_version, as_of, source, closes: {yf_symbol: {close, currency, bar_date}}}
    fx:     {schema_version, as_of, base: "USD", rates: {CCY: rate}}
    technicals: {schema_version, as_of, source: "computed", technicals: {yf_symbol:
                 {rsi_14, macd_hist, ma_50, ma_200, pct_to_ma_50, pct_to_ma_200,
                  high_52w, low_52w, pct_in_52w_range, mom_20d, mom_60d}}}   (daily; derived
                 from close_history — no new fetch)
    valuation_medians: {schema_version, as_of, source: "yfinance", by_sector / by_country:
                 {group: {trailing_pe, forward_pe, price_to_book, price_to_sales, ev_ebitda,
                  dividend_yield, n}}}   (weekly; SP1500-broad peer benchmark for Holdings)

Runs each weekday in ``weekly_collector._run_daily``. Best-effort per the module posture:
the universe read fail-softs to an empty pull (logged), and a fetch/​write error returns
an ``error`` status so the phase registry records it without aborting the daily run.

Entry point: ``python -m collectors.metron_market_data [--date YYYY-MM-DD] [--dry-run]``
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import time
from bisect import bisect_left
from datetime import date, datetime, timezone
from collections.abc import Iterable
from typing import Any, Callable

import run_units
from dates import default_run_date, default_session_date
from nousergon_lib import run_manifest
from nousergon_lib.yfinance_quiet import log_yf_coverage, quiet_yfinance, yf_quiet
from collectors.yahoo_session import YahooAuthError, call_yahoo, yahoo_info
from validators import expectations

logger = logging.getLogger(__name__)

DEFAULT_BUCKET = "alpha-engine-research"
# Metron publishes its held universe here (see metron api/services/data_spine.py).
HOLDINGS_UNIVERSE_KEY = "metron/holdings_universe.json"
# Metron also publishes a WATCHLIST-only-ticker universe (tracked but never bought,
# metron-ops#42/#121) — unioned into load_metron_universe() below so a watchlist-only
# ticker gets the SAME fundamentals/technicals/analyst/sentiment/price-history coverage a
# held position does (metron-ops#132: Brian added MU to his watchlist and it showed no
# data — every per-ticker collector fetches strictly over the held union above, so a
# never-held ticker was never in scope for any of them).
WATCHLIST_UNIVERSE_KEY = "metron/watchlist_universe.json"
#: Universe source key -> the name its status is recorded under (alpha-engine-config-I10886).
_UNIVERSE_SOURCE_NAMES = {HOLDINGS_UNIVERSE_KEY: "holdings", WATCHLIST_UNIVERSE_KEY: "watchlist"}
CLOSES_PREFIX = "market_data/eod_closes/"
FX_PREFIX = "market_data/fx/"
# History artifacts (per-symbol / per-currency) — power Metron's Performance NAV
# reconstruction (close series) + as-of-date realized/dividend FX conversion.
CLOSE_HISTORY_PREFIX = "market_data/close_history/"
# Consolidated close-history artifact containing all symbols' close series + currency map
# (one file instead of N per-ticker files — metron-ops#233). Written alongside per-ticker
# files during the transition period; the consumer prefers this when present.
CONSOLIDATED_CLOSE_HISTORY_KEY = f"{CLOSE_HISTORY_PREFIX}consolidated.json"
FX_HISTORY_PREFIX = "market_data/fx_history/"
# Factor/sector ETFs whose close-history Metron's RISK (factor model) + ATTRIBUTION
# (Brinson sector) need. These are NOT in any held universe, so unless their history is
# published here the spine has no close_history for them and risk/attribution can NEVER
# compute — metron-ops#43: the daily refresh logged `risk=False, attribution=False` with
# `NoSuchKey` reading market_data/close_history/{XLP,XLV,...}.json. Mirrors metron
# api/services/risk.py (SPY + STYLE_ETF) + portfolio_analytics.sectors.SECTOR_ETF; all USD.
RISK_FACTOR_ETFS = [
    "SPY", "MTUM", "QUAL", "USMV", "VLUE", "SIZE",  # market + iShares MSCI USA style factors
    "XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY",  # GICS sector SPDRs
]
# Tracking-proxy ETFs for late-striking mutual funds (Metron fund-NAV estimate). A mutual
# fund's NAV strikes hours after the EOD run, so its same-day move is estimated from a proxy
# ETF tracking the same exposure (metron api/services/fund_proxy.py: FNILX→SPY large-cap,
# FZILX/FTIHX→IXUS total-intl-ex-US). The FULL distinct proxy set — these are NOT held, so
# their close_history (reconcile fallback) + a dedicated intraday `fund_proxies` quote map
# (the same-day estimate) must be published here or the spine has no proxy data. SPY's
# close_history already comes via RISK_FACTOR_ETFS; the union just guarantees coverage and
# gives the live estimate a single source for every proxy. All USD.
FUND_PROXY_ETFS = ["SPY", "IXUS"]
# The real funds behind Metron's Demo household (metron api/services/demo_household.py:
# each ``DEMO-<SYM>`` is priced daily by chaining ``<SYM>``'s real close from this
# close_history, metron#530). The household's single stocks are SP1500 names, so the
# price-derived universe already carries them; its funds are not, and nobody's held
# universe is a dependable source — before this list VTI and BND had no close_history at
# all, so DEMO-VTI and DEMO-BND (~19% of the household) stayed at the fixture's 08-15
# close. VOO is listed too: it is only published today because a real tenant holds it,
# and the demo must not freeze when that holding is sold. Mirrors the non-equity rows of
# metron's ``SECURITY_META`` (drift-guarded in tests/test_metron_etf_drift_guard.py).
# Close history only: no fundamentals/technicals/intraday fan-out. All USD.
DEMO_HOUSEHOLD_FUND_ETFS = ["VTI", "VOO", "BND"]
# Reference data — GICS sector per held symbol + SPY's sector weights (Brinson
# attribution), and each held symbol's next earnings date (Calendar page). Moves
# Metron's last yfinance fetches to the spine so Metron reads ALL external data here.
SECTORS_PREFIX = "market_data/sectors/"
EARNINGS_PREFIX = "market_data/earnings/"
# Macro indicators for Metron's Macro page (FRED observation series) — Metron's last
# direct external fetch. The data macro.json artifact is latest-values-only / weekly /
# missing T10YIE+T10Y2Y, so this publishes the exact series Metron needs as history.
MACRO_PREFIX = "market_data/macro/"
# FRED series ids Metron's Macro page renders (mirrors metron INDICATORS).
METRON_MACRO_SERIES = ["FEDFUNDS", "UNRATE", "T10YIE", "DGS10", "DGS2", "T10Y2Y", "VIXCLS"]
# Fundamentals — per-holding valuation multiples + balance-sheet ratios for Metron's
# tearsheets (config#1022). Values are passed through EXACTLY as yfinance Ticker.info
# returns them (no unit conversion at the producer — no fabrication; the consumer owns
# display semantics and pins schema_version). NOTE: the weekly Finnhub
# collectors/fundamentals.py covers the ~903-name SYSTEM universe with a predictor
# feature-set; this family covers Metron's HELD universe (incl. foreign/OTC/funds
# Finnhub free tier can't price) with the wider tearsheet field set.
FUNDAMENTALS_PREFIX = "market_data/fundamentals/"
# yfinance Ticker.info keys published per symbol (artifact field == info key).
# v2 (metron Holdings metrics): added priceToBook + priceToSalesTrailing12Months so the
# Holdings table can show P/B and P/S alongside the existing P/E family.
# v3 (metron Holdings balance-sheet band): added the absolute balance-sheet fields
# (totalDebt / totalCash / ebitda / freeCashflow) the Holdings "Balance Sheet" columns
# need — cash balance, debt balance, net debt, and net-debt/EBITDA leverage.
# v4 (metron-ops#163): added trailingEps/forwardEps so the Holdings Valuation band can
# show raw EPS alongside P/E, not just the ratio.
# v5 (metron-ops#178): added bookValue/revenuePerShare/enterpriseValue — every Valuation
# multiple now has its raw input(s) in the same band (P/B -> book value/share, P/S ->
# revenue/share, EV/EBITDA -> enterprise value).
FUNDAMENTALS_INFO_KEYS = [
    "trailingPE", "forwardPE", "trailingPegRatio", "enterpriseToEbitda",
    "priceToBook", "priceToSalesTrailing12Months",
    "earningsGrowth", "revenueGrowth", "debtToEquity", "currentRatio", "quickRatio",
    "returnOnEquity", "returnOnAssets", "grossMargins", "operatingMargins",
    "totalDebt", "totalCash", "ebitda", "freeCashflow",
    "beta", "dividendYield", "marketCap", "sector", "industry",
    "trailingEps", "forwardEps",
    "bookValue", "revenuePerShare", "enterpriseValue",
]
# Technicals — per-held-symbol indicators computed from the close_history this module
# already publishes daily (zero new fetches). Slow-moving (RSI14 / 50d-200d MA / 52w
# range / momentum) so a daily refresh off the close series is plenty.
TECHNICALS_PREFIX = "market_data/technicals/"
# Valuation medians — SP1500-broad sector & country median multiples, the peer benchmark
# the Holdings "by sector → country" view bands each holding against. A small DERIVED
# aggregate (medians + member counts, no per-ticker rows). Weekly cadence (multiples move
# quarterly; the median of ~900 names is stable week to week).
VALUATION_MEDIANS_PREFIX = "market_data/valuation_medians/"
# Analyst consensus — per-held-symbol consensus rating + price targets + #analysts, the
# "consensus research" inputs to the Holdings Sentiment/Consensus band + the per-holding
# attractiveness score (metron-ops#105). FREE sources only (yfinance recommendationKey +
# targetMean/MedianPrice + numberOfAnalystOpinions, optionally Finnhub rating buckets via
# the canonical analyst_sources adapters). Forward consensus EPS/revenue ESTIMATES are a
# PAID feed (IBES/Visible Alpha) — NOT emitted here; the consumer scaffolds those columns
# as "N/A · paid feed" and they populate when metron-ops#107 wires the paid source.
ANALYST_PREFIX = "market_data/analyst/"
# News sentiment — per-held-symbol latest LM (Loughran-McDonald) sentiment + event
# rollup, the "sentiment" input to the Holdings Sentiment/Consensus band + attractiveness
# score (metron-ops#105). A JSON PROJECTION of the held-universe latest slice of the
# upstream `data/news_aggregates_daily/` parquet (per-(ticker,date) time series — correctly
# parquet for its analytical role). Projecting to JSON here keeps Metron's spine readers
# uniform (no pyarrow in the API) — right format at each layer.
SENTIMENT_PREFIX = "market_data/sentiment/"
# yfinance Ticker.info keys the valuation-medians pass reads per universe symbol. Mirrors
# the multiple subset of FUNDAMENTALS_INFO_KEYS (same source + semantics as the per-holding
# fundamentals → the band and the row are directly comparable) plus sector/country to group.
VALUATION_MEDIAN_KEYS = [
    "trailingPE", "forwardPE", "priceToBook",
    "priceToSalesTrailing12Months", "enterpriseToEbitda", "dividendYield",
]
# Intraday — last/open/prior-close per held symbol, refreshed every 15 min during US
# regular trading hours by a systemd timer on the trading box (config#1023). Single
# `latest.json` key (no dated files — 26 writes/day would litter the prefix). The same
# artifact also carries the major-index proxies (see INDEX_PROXY_SYMBOLS).
INTRADAY_PREFIX = "market_data/intraday/"
# Major US-index ETF proxies for Metron's Overview "markets" strip — refreshed in the
# same intraday run (market context, fetched independent of the held universe). The
# index VALUES (^GSPC / ^IXIC / ^NDX / ^RUT) carry a separate index license; the tradeable
# ETF prices are ordinary equity trades, so the ETF is published as the index proxy and
# Metron maps each symbol to the index it tracks. ONEQ (Nasdaq Composite) and QQQ
# (Nasdaq-100) are both carried because the broad Composite and the mega-cap-100 routinely
# diverge intraday — the headline "Nasdaq" most readers see is the Composite. Quotes land
# under the artifact's `indices` key (same per-symbol shape as held `quotes`).
# DIA (Dow Jones Industrial Average) added 2026-11-04 (Brian): the Holdings stats strip tracks
# the Dow, S&P 500, Nasdaq Composite, Nasdaq 100 and Russell 2000.
INDEX_PROXY_SYMBOLS = ["DIA", "SPY", "ONEQ", "QQQ", "IWM"]
# Technical ratings — the intraday sibling of TECHNICALS_PREFIX's per-symbol `rating`
# object (metron-ops#293). Computed inside collect_intraday from the SAME fetch that
# produces `quotes` (no new vendor call): today's `last` is appended/replaces a
# same-dated bar onto the published close_history and re-rated, so the Holdings rating
# refreshes every intraday tick rather than waiting for the next EOD run. Single
# key UNDER INTRADAY_PREFIX: it is written by the same session-gated run, so it shares that
# prefix's dashboard-role PutObject grant and its ARTIFACT_REGISTRY session-gated exemption.
# (A separate prefix needed a new grant on a role at its 10,240-byte inline-policy ceiling.)
TECHNICAL_RATINGS_KEY = f"{INTRADAY_PREFIX}technical_ratings.json"
TECHNICAL_RATINGS_SCHEMA_VERSION = 2  # v2: additive `rating_version` per rating (metron-ops#297)
CLOSES_SCHEMA_VERSION = 1
FX_SCHEMA_VERSION = 1
CLOSE_HISTORY_SCHEMA_VERSION = 1
# Additive per-artifact provenance field (config#1865) documenting close_history's price
# basis now that it's primarily sourced from the dividend-adjusted price_cache rather than
# an independent split-only-adjusted yfinance fetch — see _price_cache_close_history's
# docstring for the full basis-change rationale. Old consumers pinned only on
# schema_version/yf_symbol/currency/closes ignore the extra key (no shape break).
CLOSE_HISTORY_ADJUSTMENT_BASIS = "dividend_adjusted"
FX_HISTORY_SCHEMA_VERSION = 1
SECTORS_SCHEMA_VERSION = 2  # v2: additive `countries` map (yf_symbol → country of domicile)
EARNINGS_SCHEMA_VERSION = 1
MACRO_SCHEMA_VERSION = 2  # v2: added next_release (per series) + release_events (metron-ops#49)
FUNDAMENTALS_SCHEMA_VERSION = 5  # v5: + bookValue/revenuePerShare/enterpriseValue (metron-ops#178)
INTRADAY_SCHEMA_VERSION = 3  # v3: additive `fund_proxies` map (mutual-fund tracking-proxy ETF quotes)
TECHNICALS_SCHEMA_VERSION = 4  # v4: additive `rating.rating_version` (metron-ops#297); v3 added `rating` (metron-ops#293)
SECURITY_PERFORMANCE_SCHEMA_VERSION = 1
SECURITY_PERFORMANCE_PREFIX = "market_data/security_performance/"
VALUATION_MEDIANS_SCHEMA_VERSION = 1
ANALYST_SCHEMA_VERSION = 1  # consensus rating + price targets + #analysts (free sources)
SENTIMENT_SCHEMA_VERSION = 1  # LM news sentiment + event rollup (held-universe latest slice)
BASE_CURRENCY = "USD"
DEFAULT_HISTORY_PERIOD = "10y"  # mirrors the predictor price_cache 10y convention
# Calendar lookback for a "latest bar on or before D" fetch (closes / fx): covers a
# holiday-stretched week so D's (or the prior session's) bar is always inside the
# window. Replaces ``period="5d"``, which ended at vendor "now" (alpha-engine-config-I10893).
LATEST_BAR_LOOKBACK = "10d"
BENCHMARK = "SPY"  # the attribution benchmark whose GICS sector weights we publish

# yfinance ``funds_data.sector_weightings`` snake_case keys → canonical GICS label
# (the Title-Case labels ``Ticker.info['sector']`` returns). Stable GICS reference;
# mirrored from metron portfolio_analytics/sectors.
_FUNDS_SECTOR_KEY = {
    "technology": "Technology", "financial_services": "Financial Services",
    "healthcare": "Healthcare", "consumer_cyclical": "Consumer Cyclical",
    "consumer_defensive": "Consumer Defensive", "energy": "Energy",
    "industrials": "Industrials", "basic_materials": "Basic Materials",
    "utilities": "Utilities", "realestate": "Real Estate",
    "communication_services": "Communication Services",
}

_YFINANCE_BATCH_SIZE = 100
_YFINANCE_BATCH_DELAY = 2  # seconds between batches (rate-limit courtesy)

# A close source maps yf_symbols → {yf_symbol: (close, bar_date_iso)}. Default is
# yfinance; tests inject their own. Mirrors the price-source seam in the Metron consumer.
CloseSource = Callable[[list[str]], dict[str, tuple[float, str]]]
# An FX source maps currencies → {currency: rate} (base per 1 unit of currency).
FxSource = Callable[[list[str]], dict[str, float]]
# History sources map symbols/currencies → {key: [(date_iso, value), …]} ascending.
CloseHistorySource = Callable[[list[str]], dict[str, list[tuple[str, float]]]]
FxHistorySource = Callable[[list[str]], dict[str, list[tuple[str, float]]]]
# Reference sources: sectors maps yf_symbols → {yf_symbol: gics}; countries maps
# yf_symbols → {yf_symbol: country-of-domicile}; benchmark weights is a
# 0-arg → {sector: weight}; earnings maps yf_symbols → {yf_symbol: date_iso}.
SectorSource = Callable[[list[str]], dict[str, str]]
CountrySource = Callable[[list[str]], dict[str, str]]
BenchmarkWeightsSource = Callable[[], dict[str, float]]
# Earnings and macro additionally take the RUN DATE, and every implementation must
# select its window from that argument rather than from the wall clock
# (alpha-engine-config-I11216). Both artifacts are windowed views of a moving
# vendor feed -- "the next earnings date on or after X", "two years of
# observations ending at X" -- so a source reading `utcnow()` silently makes a
# replay of trading day D produce D+N's content under D's `as_of` stamp. Measured
# 2026-09-20 replaying 2026-09-18: 15 symbols whose earnings fell on 09-18/09-19
# vanished from `market_data/earnings/latest.json`, and every FRED series came
# back one observation short. The anchor is in the SIGNATURE, not defaulted
# inside the callee, so an unanchored source cannot be written by accident.
EarningsSource = Callable[[list[str], date], dict[str, str]]
# A macro source maps FRED series ids → {series_id: [(date_iso, value), …]} ascending.
MacroSource = Callable[[list[str], date], dict[str, list[tuple[str, float]]]]
# A fundamentals source maps yf_symbols → {yf_symbol: {info_key: value}}.
FundamentalsSource = Callable[[list[str]], dict[str, dict]]
# An analyst source maps yf_symbols → {yf_symbol: {consensus_rating, mean_target, …}}.
AnalystSource = Callable[[list[str]], dict[str, dict]]
# A sentiment source maps yf_symbols → {yf_symbol: {sentiment, n_articles, …}}.
SentimentSource = Callable[[list[str]], dict[str, dict]]
# An intraday source maps yf_symbols → {yf_symbol: quote dict} (see _yfinance_intraday).
IntradaySource = Callable[[list[str]], dict[str, dict]]
# A valuation source maps yf_symbols → {yf_symbol: {multiple_key|sector|country: value}}
# (the multiples + classification the medians pass groups on; see _yfinance_valuation).
ValuationSource = Callable[[list[str]], dict[str, dict]]
# A medians universe source returns the broad (SP1500 ∪ held) yf_symbol list to benchmark.
MediansUniverseSource = Callable[[], list[str]]


# ── Universe read ───────────────────────────────────────────────────────────


#: The unit whose run manifest records when the universe was read. D22 is the
#: reference collector (`collect_reference`), the earliest consumer of the
#: universe in a trading day's run, so its start is the instant an inferred pin
#: is taken from (`alpha-engine-config-I11216`).
UNIVERSE_PIN_UNIT_ID = "D22"


#: What each universe source answered on the most recent universe load
#: (alpha-engine-config-I10886). The loaders below are fail-soft by design, so a
#: denied or missing source contributes nothing and the union still looks whole;
#: this record is how a publisher tells "the population was 65" from "the 903
#: constituents never loaded". Reset by ``load_price_derived_universe``; read by
#: ``collect_technicals``. Single-threaded collector, so a module record is safe.
_UNIVERSE_SOURCES: dict[str, dict] = {}
#: The constituent half of the most recent price-derived universe, so a publisher can
#: tell a constituent gap (counts against the floor) from a Metron-only instrument that
#: never prices (config#1029, a declared exclusion).
_LAST_SP1500_SYMBOLS: set[str] = set()


def _record_universe_source(name: str, status: str, count: int, detail: str = "") -> None:
    entry: dict[str, Any] = {"status": status, "count": count}
    if detail:
        entry["detail"] = detail[:200]
    _UNIVERSE_SOURCES[name] = entry


def _read_metron_universe_holdings(bucket: str, s3_client: Any, key: str) -> list[dict]:
    """Read one Metron universe artifact's ``holdings`` list. Fail-soft per artifact: a
    missing object / no creds / parse error contributes nothing (logged) rather than
    aborting the caller's union.

    Under a shadow replay the object is read at the VERSION the replayed day's
    run actually saw, not at whatever is current now
    (`alpha-engine-config-I11216`). The universe is overwritten in place about
    three times a day, so an unpinned replay grades one day's holdings against
    another's: on 2026-09-18, replayed on 09-20, that put 15 symbols in v1's
    output and none in the shadow's, across four unrelated artifacts. Outside a
    replay there is no pin and this reads the current object, which is what
    production means.
    """
    pin = None
    try:
        from shadow.pinned_inputs import pin_for

        pin = pin_for(s3_client, bucket, key, unit_id=UNIVERSE_PIN_UNIT_ID)
    except Exception as exc:  # noqa: BLE001 - see the three-part rationale below
        # DELIBERATE degrade, recorded at WARNING rather than debug.
        # (a) Failure mode swallowed: the pin could not be resolved at all —
        #     `shadow.pinned_inputs` would not import, or the manifest/version
        #     lookup raised. NOT the ordinary "no replay is running" case,
        #     which `pin_for` answers as an `unpinned` Pin without raising.
        # (b) The primary deliverable survives: the universe is still read,
        #     from the CURRENT object, which is exactly what production does.
        # (c) Recording surface: this WARNING line, in the collector's own log
        #     and its CloudWatch group. It is at WARNING and not debug on
        #     purpose — inside a shadow replay this means the run silently went
        #     back to reading today's inputs, which is the defect
        #     `alpha-engine-config-I11216` exists to remove, and the parity
        #     report would then show membership diffs with no stated cause.
        logger.warning(
            "[metron_market_data] input pinning unavailable for %s (%s) — reading the "
            "CURRENT object. Harmless in production; inside a shadow replay this means "
            "the run is reading today's inputs rather than the replayed day's "
            "(alpha-engine-config-I11216).",
            key, exc,
        )
    try:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Key": key}
        if pin is not None and pin.is_pinned:
            kwargs["VersionId"] = pin.version_id
            logger.info(
                "[metron_market_data] %s pinned to version %s (%s: %s)",
                key, pin.version_id, pin.basis, pin.detail,
            )
        obj = s3_client.get_object(**kwargs)
        data = json.loads(obj["Body"].read())
        rows = [
            {"yf_symbol": str(h["yf_symbol"]).strip(), "currency": str(h.get("currency", "USD")).strip()}
            for h in data.get("holdings", [])
            if str(h.get("yf_symbol", "")).strip()
        ]
        _record_universe_source(_UNIVERSE_SOURCE_NAMES.get(key, key), "ok", len(rows))
        return rows
    except Exception as e:  # missing object, no creds, parse error, etc.
        logger.warning("[metron_market_data] %s unavailable (%s) — no contribution", key, e)
        _record_universe_source(
            _UNIVERSE_SOURCE_NAMES.get(key, key), "unavailable", 0, type(e).__name__
        )
        return []


def load_metron_universe(bucket: str, s3_client: Any) -> tuple[list[dict], list[str]]:
    """Read Metron's published universe → ``(holdings, currencies)`` — the UNION of the
    held-ticker universe and the watchlist-only-ticker universe (metron-ops#132), so a
    ticker Brian is only watching (never bought) gets the same per-ticker coverage a held
    position does everywhere this feeds: fundamentals/technicals/analyst/sentiment,
    close/FX history, and the valuation-medians benchmark set.

    ``holdings`` = ``[{"yf_symbol", "currency"}, …]``, deduped by yf_symbol — a symbol in
    BOTH universes keeps the held-universe currency (it's the economically authoritative
    one for a real position). ``currencies`` = distinct non-USD currencies across both.
    Fail-soft per artifact (see ``_read_metron_universe_holdings``): either missing / no
    creds / parse error contributes nothing rather than aborting the daily run."""
    watched = _read_metron_universe_holdings(bucket, s3_client, WATCHLIST_UNIVERSE_KEY)
    held = _read_metron_universe_holdings(bucket, s3_client, HOLDINGS_UNIVERSE_KEY)
    by_yf: dict[str, str] = {h["yf_symbol"]: h["currency"] for h in watched}
    by_yf.update({h["yf_symbol"]: h["currency"] for h in held})  # held wins on conflict
    holdings = [{"yf_symbol": yf, "currency": ccy} for yf, ccy in sorted(by_yf.items())]
    currencies = sorted({ccy for ccy in by_yf.values() if ccy and ccy != "USD"})
    watchlist_only = {h["yf_symbol"] for h in watched} - {h["yf_symbol"] for h in held}
    logger.info(
        "[metron_market_data] universe: %d instruments (%d held, %d watchlist-only), %d non-USD currencies",
        len(holdings), len(held), len(watchlist_only), len(currencies),
    )
    return holdings, currencies


def _load_sp1500_symbols(bucket: str) -> set[str]:
    """S&P 500 + 400 yf_symbols from the fleet constituents artifact. Fail-soft → ∅."""
    symbols: set[str] = set()
    try:
        from collectors import constituents

        art = constituents.load_from_s3(bucket)
        for t in (art or {}).get("tickers", []) or []:
            if str(t).strip():
                symbols.add(str(t).strip())
    except Exception as e:
        logger.warning("[metron_market_data] constituents universe unavailable (%s)", e)
        _record_universe_source("constituents", "unavailable", 0, type(e).__name__)
        return symbols
    # An answer with no tickers is not a population of zero (alpha-engine-config-I10886).
    _record_universe_source("constituents", "ok" if symbols else "empty", len(symbols))
    return symbols


def load_price_derived_universe(bucket: str, s3_client: Any) -> tuple[list[dict], list[str]]:
    """Universe for price-derived spine artifacts: **SP1500 ∪ Metron held ∪ watchlist**.

    One daily pass covers the research scanner universe plus Metron's foreign/OTC/fund
    delta so overlap tickers (AAPL, MU, …) share a single close_history + derived-metrics
    spine. SP1500-only symbols default to USD; held-universe currency wins on conflict.
    Fundamentals/analyst/sentiment stay on ``load_metron_universe()`` (held-scoped)."""
    _UNIVERSE_SOURCES.clear()
    metron_holdings, _ = load_metron_universe(bucket, s3_client)
    ccy_by_yf = {h["yf_symbol"]: h["currency"] for h in metron_holdings}
    sp1500 = _load_sp1500_symbols(bucket)
    _LAST_SP1500_SYMBOLS.clear()
    _LAST_SP1500_SYMBOLS.update(sp1500)
    all_yf = sorted(sp1500 | set(ccy_by_yf))
    if not all_yf:
        return [], []
    holdings = [{"yf_symbol": yf, "currency": ccy_by_yf.get(yf, "USD")} for yf in all_yf]
    currencies = sorted({
        ccy for yf in all_yf for ccy in [ccy_by_yf.get(yf, "USD")] if ccy and ccy != "USD"
    })
    metron_only = set(ccy_by_yf) - sp1500
    logger.info(
        "[metron_market_data] price-derived universe: %d symbols (%d SP1500, %d metron-only)",
        len(holdings), len(sp1500), len(metron_only),
    )
    return holdings, currencies


# ── yfinance fetchers (default sources) ─────────────────────────────────────
#
# The yfinance log-noise chokepoint (quiet_yfinance / yf_quiet / log_yf_coverage)
# now lives in the cross-repo source of truth nousergon_lib.yfinance_quiet (krepis),
# lifted out of the former in-repo collectors/yfinance_quiet.py once the same bug
# class recurred through collectors/prices.py (2026-06-19, config#1029 follow-up;
# config#1161). The underscored names below are kept as thin backward-compat
# aliases so existing call sites + tests read unchanged.

_quiet_yfinance = quiet_yfinance
_yf_quiet = yf_quiet

# Metron-specific coverage context: many holdings are non-listed instruments
# (e.g. 401(k) CITs) yfinance can never price — they're broker-snapshot-priced
# and belong out of the published universe (config#1029).
_METRON_COVERAGE_NOTE = (
    "non-listed instruments (e.g. 401(k) CITs) are broker-snapshot-priced in "
    "Metron and belong out of the published universe (config#1029)"
)


#: Coverage below which a per-symbol yfinance pass is a vendor COLLAPSE, not a
#: thin day: the fetcher raises :class:`YfCoverageCollapse` and the unit publishes
#: nothing, so the previous artifact stands (alpha-engine-config-I11578).
#: Healthy shadow runs 2026-09-18..23 over the 75-symbol held universe: sectors
#: 61 (0.81), fundamentals 65-66 (0.87-0.88), earnings 60 (0.80), analyst 60
#: (0.80). Collapses: sectors 19 (0.25) on 09-22; sectors 0 and fundamentals 43
#: (0.57) on 09-24 under HTTP 401. The ~8 CUSIPs and 401(k) CITs that never price
#: are inside the healthy figures.
METRON_YF_COVERAGE_FLOOR = 0.70
#: A ratio over fewer requested symbols than this is not evidence of a collapse.
METRON_YF_COVERAGE_MIN_REQUESTED = 20


class YfCoverageCollapse(RuntimeError):
    """A per-symbol yfinance pass covered less than its declared floor."""


def _log_yf_coverage(
    kind: str,
    requested: list[str],
    covered: dict | set,
    *,
    error_on_empty: bool = False,
    floor: float | None = None,
) -> None:
    """Metron wrapper over :func:`nousergon_lib.yfinance_quiet.log_yf_coverage` (config#1029).

    With ``floor``, a pass over at least ``METRON_YF_COVERAGE_MIN_REQUESTED``
    symbols that covers less than ``floor`` of them logs ERROR and raises
    :class:`YfCoverageCollapse`, so the unit fails instead of overwriting its
    artifact with a near-empty one (alpha-engine-config-I11578)."""
    log_yf_coverage(
        logger, kind, requested, covered,
        error_on_empty=error_on_empty, note=_METRON_COVERAGE_NOTE,
    )
    wanted = set(requested)
    if floor is None or len(wanted) < METRON_YF_COVERAGE_MIN_REQUESTED:
        return
    ratio = len(wanted & set(covered)) / len(wanted)
    if ratio < floor:
        msg = (
            f"{kind}: yfinance covered {len(wanted & set(covered))}/{len(wanted)} symbols "
            f"({ratio:.2f}), below the {floor:.2f} collapse floor; refusing to publish a "
            "near-empty artifact (alpha-engine-config-I11578)"
        )
        logger.error("[metron_market_data] %s", msg)
        raise YfCoverageCollapse(msg)


# ── Day-D session close from intraday bars (alpha-engine-config-I11548) ─────
#
# yfinance's DAILY series stops carrying a European listing's day-D bar once
# that exchange's local date has rolled to D+1, and does not carry it again
# until its finalized daily store catches up, the next US afternoon.
# Measured on the D20/D21 parity reports and shadow objects for 2026-09-21..24:
#   * v1 fetched at 20:09-20:15 UTC and carried day D for NOVN.SW, RMS.PA, SU.PA
#     on all four days;
#   * the standalone shadow fetched at 22:45-22:52 UTC and carried D-1 for
#     exactly those three on all four days, while D05.SI and every US listing
#     carried D;
#   * 2026-09-24 ran with the request end pushed to D+2 (nousergon-data PR1925)
#     and still carried D-1, and no fetch-boundary clip fired, so the vendor
#     answered with nothing dated D rather than something dated after D. The
#     request window was not the cause, and it is back to ``history_window``.
#
# An intraday bar carries its own exchange-local timestamp and is served as the
# session trades, not from the lagging daily store. (That was not measurable
# where this was written, which had no route to the vendor; the next shadow
# run is the measurement, and a miss degrades to the truthful D-1 path below.)
# So a symbol whose daily fetch ends one session before D
# (``_lagging_by_one_session``) gets D's close from D's own intraday session,
# only after that
# session has ended by the vendor's declared regular-session end. The bar_date
# stays truthful: a symbol with no complete day-D intraday session keeps its
# earlier bar_date and is reported as stale (``_log_stale_bars``); it is never
# relabelled.

#: Intraday interval for the day-D session close. Hourly bars are served for
#: ~730 days, so a ``--date D`` rerun weeks later can still take this path.
SESSION_CLOSE_INTERVAL = "1h"
#: Only a daily series that ends within this many calendar days before D is
#: "lagging by the rollover" (D-1, or the Friday before a Monday D plus one
#: holiday). A series that ends earlier has stopped for another reason, and
#: one intraday close after that gap would not be the missing bar.
SESSION_CLOSE_MAX_LAG_DAYS = 5


def _lagging_by_one_session(last_bar: str, trading_day: str) -> bool:
    """True when a daily series ending at ``last_bar`` lacks only D's bar."""
    gap = (date.fromisoformat(trading_day[:10]) - date.fromisoformat(last_bar[:10])).days
    return 0 < gap <= SESSION_CLOSE_MAX_LAG_DAYS


def _session_close_from_intraday(
    bars: Any, meta: Any, trading_day: date, now_utc: Any, *, label: str,
) -> float | None:
    """Day ``trading_day``'s regular-session close from one symbol's intraday
    ``bars`` (tz-aware, exchange time, regular session only) and the chart
    ``meta`` returned with them, or ``None`` when the bars do not prove a
    complete session on that exchange-local date.

    A session counts as complete only when the vendor's own ``tradingPeriods``
    declares its regular end for that date and ``now_utc`` is past it. The value
    is ``regularMarketPrice`` when ``regularMarketTime`` falls on that date at or
    after the last bar, because that is the session's final print including any
    closing auction, and the same number the vendor's live daily row carries.
    Otherwise it is the last regular-session bar's close."""
    import pandas as pd

    if bars is None or len(bars) == 0 or "Close" not in getattr(bars, "columns", ()):
        return None
    idx = pd.DatetimeIndex(bars.index)
    if idx.tz is None:
        logger.warning("[metron_market_data] session close %s: intraday index has no timezone", label)
        return None
    bars = bars.loc[idx.date == trading_day].dropna(subset=["Close"])
    if bars.empty:
        return None
    try:
        periods = meta.get("tradingPeriods") if meta is not None else None
        ends = [] if periods is None else [
            pd.Timestamp(e) for d, e in zip(periods.index, periods["end"]) if d.date() == trading_day
        ]
    except Exception as e:  # noqa: BLE001 -- recorded below: unknown end means no fill, never a guess
        logger.warning("[metron_market_data] session close %s: tradingPeriods unreadable: %s", label, e)
        ends = []
    if not ends:
        logger.warning(
            "[metron_market_data] session close %s: no declared regular-session end for %s; "
            "not taking an intraday close", label, trading_day,
        )
        return None
    if pd.Timestamp(now_utc) < ends[-1]:
        logger.info(
            "[metron_market_data] session close %s: %s session ends %s, still open at %s",
            label, trading_day, ends[-1], now_utc,
        )
        return None
    close = float(bars["Close"].iloc[-1])
    rmt = meta.get("regularMarketTime") if meta is not None else None
    rmp = meta.get("regularMarketPrice") if meta is not None else None
    if isinstance(rmt, pd.Timestamp) and rmt.tzinfo is not None and rmp is not None:
        rmt_local = rmt.tz_convert(idx.tz)
        if rmt_local.date() == trading_day and rmt_local >= bars.index[-1] and float(rmp) > 0:
            close = float(rmp)
    return round(close, 6)


@_yf_quiet
def _yfinance_session_closes(
    yf_symbols: list[str], *, trading_day: "str | date", now_utc: Any = None,
) -> dict[str, float]:
    """``{yf_symbol: close}`` for each symbol whose day-D regular session is
    complete in its intraday bars (see :func:`_session_close_from_intraday`).
    Per-symbol requests, because the exchange timezone is per listing and the
    caller only asks for the few symbols whose daily series ends before D.
    Symbols with no provable session are omitted, never filled."""
    if not yf_symbols:
        return {}
    try:
        import pandas as pd
        import yfinance as yf
    except ImportError:  # pragma: no cover
        return {}
    day = date.fromisoformat(str(trading_day)[:10])
    now = pd.Timestamp.now(tz="UTC") if now_utc is None else pd.Timestamp(now_utc)
    # Date-only bounds are read in the listing's own timezone: [D, D+1) local.
    start, end = day.isoformat(), (pd.Timestamp(day) + pd.Timedelta(days=1)).date().isoformat()
    out: dict[str, float] = {}
    for sym in yf_symbols:
        try:
            ticker = yf.Ticker(sym)
            bars = ticker.history(
                start=start, end=end, interval=SESSION_CLOSE_INTERVAL,
                prepost=False, auto_adjust=False,
            )
            close = _session_close_from_intraday(
                bars, ticker.history_metadata, day, now, label=sym,
            )
        except Exception as e:  # noqa: BLE001 -- one symbol's miss keeps its truthful earlier bar
            logger.warning("[metron_market_data] session close fetch failed for %s: %s", sym, e)
            continue
        if close is not None:
            out[sym] = close
    if out:
        logger.warning(
            "[metron_market_data] daily series ended before %s for %d symbol(s); took the "
            "day-%s close from each one's completed intraday session (alpha-engine-config-I11548): %s",
            day, len(out), day, ", ".join(f"{s}={c}" for s, c in sorted(out.items())),
        )
    return out


def _log_stale_bars(kind: str, bar_dates: dict[str, str], trading_day: "str | date") -> dict[str, str]:
    """Report every symbol whose published latest bar is older than D, and return
    them as ``{yf_symbol: bar_date}``. The bar_date on the artifact is already
    truthful; this puts it on the run's log and result so a stale close is not
    only discoverable by diffing (alpha-engine-config-I11548)."""
    day = str(trading_day)[:10]
    stale = {s: d for s, d in sorted(bar_dates.items()) if d < day}
    if stale:
        logger.warning(
            "[metron_market_data] %s: %d symbol(s) published with a latest bar before %s: %s",
            kind, len(stale), day, ", ".join(f"{s}@{d}" for s, d in stale.items()),
        )
    return stale


@_yf_quiet
def _yfinance_closes(
    yf_symbols: list[str], *, trading_day: "str | date | None" = None,
) -> dict[str, tuple[float, str]]:
    """Latest daily close on or before ``trading_day`` per yf_symbol via yfinance →
    ``{yf_symbol: (close, bar_date)}``. Foreign listings (``.HK``/``.PA``/…) resolve
    natively. Unpriceable symbols omitted. The fetch is bounded by
    ``[trading_day − 10d, trading_day]`` (alpha-engine-config-I10893) so a rerun for D
    executed on D+1 never reports D+1's partial session as D's close; ``None`` resolves
    to the last closed session (``dates.default_run_date``), never wall-clock now.
    A symbol whose daily series ends before D takes D's close from its completed
    intraday session when the vendor has one (:func:`_yfinance_session_closes`,
    alpha-engine-config-I11548); otherwise it keeps its truthful earlier bar_date."""
    from dates import FutureBarError, clip_to_trading_day, default_run_date, history_window

    trading_day = str(trading_day) if trading_day is not None else default_run_date()
    start, end_excl = history_window(trading_day, LATEST_BAR_LOOKBACK)
    try:
        import pandas as pd
        import yfinance as yf
    except ImportError:  # pragma: no cover - yfinance/pandas are prod deps
        logger.warning("[metron_market_data] yfinance/pandas unavailable")
        return {}

    out: dict[str, tuple[float, str]] = {}
    batches = [yf_symbols[i:i + _YFINANCE_BATCH_SIZE] for i in range(0, len(yf_symbols), _YFINANCE_BATCH_SIZE)]
    for i, batch in enumerate(batches):
        if i > 0:
            time.sleep(_YFINANCE_BATCH_DELAY)
        try:
            raw = yf.download(
                tickers=batch[0] if len(batch) == 1 else batch,
                start=start.isoformat(), end=end_excl.isoformat(), interval="1d", auto_adjust=False,
                progress=False, group_by="ticker", threads=True,
            )
            is_multi = isinstance(raw.columns, pd.MultiIndex)
            for sym in batch:
                try:
                    df = (raw[sym] if is_multi else raw).copy()
                    df.index = pd.to_datetime(df.index)
                    df = clip_to_trading_day(df.dropna(subset=["Close"]), trading_day, label=f"closes[{sym}]")
                    if df.empty:
                        continue
                    last = df.iloc[-1]
                    bar_date = df.index[-1].date().isoformat()
                    out[sym] = (round(float(last["Close"]), 4), bar_date)
                except FutureBarError:
                    raise  # I10794: a refused future bar fails the read, never a per-symbol miss
                except Exception as e:
                    logger.warning("[metron_market_data] close extract failed for %s: %s", sym, e)
        except FutureBarError:
            raise  # I10794
        except Exception as e:
            logger.warning("[metron_market_data] yfinance close batch failed: %s", e)
    behind = sorted(s for s, (_c, d) in out.items() if _lagging_by_one_session(d, trading_day))
    for sym, close in _yfinance_session_closes(behind, trading_day=trading_day).items():
        out[sym] = (round(close, 4), trading_day[:10])
    logger.info("[metron_market_data] closes: %d/%d symbols priced", len(out), len(yf_symbols))
    _log_yf_coverage("closes", yf_symbols, out, error_on_empty=True)
    return out


@_yf_quiet
def _yfinance_fx(
    currencies: list[str], base: str = BASE_CURRENCY, *, trading_day: "str | date | None" = None,
) -> dict[str, float]:
    """Latest FX rate on or before ``trading_day`` per currency via yfinance
    ``{CCY}{BASE}=X`` → ``{CCY: rate}`` (``base`` per 1 unit of ``CCY``). Unresolvable
    pairs omitted — no fabrication. Bounded like :func:`_yfinance_closes`
    (alpha-engine-config-I10893)."""
    if not currencies:
        return {}
    from dates import FutureBarError, clip_to_trading_day, default_run_date, history_window

    trading_day = str(trading_day) if trading_day is not None else default_run_date()
    start, end_excl = history_window(trading_day, LATEST_BAR_LOOKBACK)
    try:
        import pandas as pd
        import yfinance as yf
    except ImportError:  # pragma: no cover
        logger.warning("[metron_market_data] yfinance/pandas unavailable for FX")
        return {}

    pairs = {f"{c}{base}=X": c for c in currencies if c and c != base}
    if not pairs:
        return {}
    out: dict[str, float] = {}
    try:
        raw = yf.download(
            tickers=list(pairs) if len(pairs) > 1 else next(iter(pairs)),
            start=start.isoformat(), end=end_excl.isoformat(), interval="1d", auto_adjust=False,
            progress=False, group_by="ticker", threads=True,
        )
        is_multi = isinstance(raw.columns, pd.MultiIndex)
        for pair, ccy in pairs.items():
            try:
                df = (raw[pair] if is_multi else raw).copy()
                df = clip_to_trading_day(df.dropna(subset=["Close"]), trading_day, label=f"fx[{pair}]")
                if df.empty:
                    continue
                out[ccy] = round(float(df.iloc[-1]["Close"]), 6)
            except FutureBarError:
                raise  # I10794: a refused future bar fails the read, never a per-pair miss
            except Exception as e:
                logger.warning("[metron_market_data] FX extract failed for %s: %s", pair, e)
    except FutureBarError:
        raise  # I10794
    except Exception as e:
        logger.warning("[metron_market_data] yfinance FX batch failed: %s", e)
    logger.info("[metron_market_data] fx: %d/%d currencies resolved", len(out), len(pairs))
    _log_yf_coverage("fx", list(pairs.values()), out)
    return out


@_yf_quiet
def _yf_history(
    symbols: list[str], period: str, *, trading_day: "str | date", is_fx: bool = False,
    base: str = BASE_CURRENCY, auto_adjust: bool = False,
) -> dict[str, list[tuple[str, float]]]:
    """Daily close series per symbol via yfinance over ``[trading_day − period,
    trading_day]`` → ``{key: [(bar_date, close), …]}`` ascending. The window is
    explicit ``start``/``end`` derived from ``trading_day`` (required,
    alpha-engine-config-I10893) — never ``period=``, which ends at vendor "now" and
    published a pre-close D+1 bar into ``fx_history`` on a ``--date D`` rerun, with a
    start that drifted with wall-clock time. ``is_fx`` maps a currency to the
    ``{CCY}{BASE}=X`` pair and keys the result by the bare currency. Empty series omitted.
    ``auto_adjust`` selects the basis (config#1865): ``False`` (default) is split-adjusted-
    only; ``True`` is dividend-adjusted, matching the price_cache basis (see
    ``_yfinance_close_history_dividend_adjusted``, the gap-fill fallback used by
    ``_price_cache_close_history``)."""
    try:
        import pandas as pd
        import yfinance as yf
    except ImportError:  # pragma: no cover
        logger.warning("[metron_market_data] yfinance/pandas unavailable for history")
        return {}

    from dates import FutureBarError, clip_to_trading_day, history_window

    targets = {f"{c}{base}=X": c for c in symbols if c and c != base} if is_fx else {s: s for s in symbols if s}
    if not targets:
        return {}
    start, end_excl = history_window(trading_day, period)
    out: dict[str, list[tuple[str, float]]] = {}
    keys = list(targets)
    batches = [keys[i:i + _YFINANCE_BATCH_SIZE] for i in range(0, len(keys), _YFINANCE_BATCH_SIZE)]
    for i, batch in enumerate(batches):
        if i > 0:
            time.sleep(_YFINANCE_BATCH_DELAY)
        try:
            raw = yf.download(tickers=batch[0] if len(batch) == 1 else batch,
                              start=start.isoformat(), end=end_excl.isoformat(),
                              interval="1d", auto_adjust=auto_adjust, progress=False, group_by="ticker", threads=True)
            is_multi = isinstance(raw.columns, pd.MultiIndex)
            for key in batch:
                try:
                    df = (raw[key] if is_multi else raw).copy()
                    df.index = pd.to_datetime(df.index)
                    df = clip_to_trading_day(df.dropna(subset=["Close"]), trading_day, label=f"history[{key}]")
                    if df.empty:
                        continue
                    out[targets[key]] = [(d.date().isoformat(), round(float(c), 6)) for d, c in df["Close"].items()]
                except FutureBarError:
                    raise  # I10794: a refused future bar fails the read, never a per-series miss
                except Exception as e:
                    logger.warning("[metron_market_data] history extract failed for %s: %s", key, e)
        except FutureBarError:
            raise  # I10794
        except Exception as e:
            logger.warning("[metron_market_data] yfinance history batch failed: %s", e)
    if not is_fx:
        # alpha-engine-config-I11548: the day-D bar a listing's daily series lacks,
        # from its completed intraday session. The session's last price is the
        # adjusted close too: an adjustment only rescales bars BEFORE an event.
        day = str(trading_day)[:10]
        behind = sorted(s for s, series in out.items() if _lagging_by_one_session(series[-1][0], day))
        for sym, close in _yfinance_session_closes(behind, trading_day=day).items():
            out[sym] = [*out[sym], (day, close)]
    logger.info("[metron_market_data] history: %d/%d series captured", len(out), len(targets))
    _log_yf_coverage("fx_history" if is_fx else "close_history", list(targets.values()), out)
    return out


def _yfinance_close_history(
    yf_symbols: list[str], period: str = DEFAULT_HISTORY_PERIOD, *, trading_day: "str | date",
) -> dict[str, list[tuple[str, float]]]:
    """Legacy split-only-adjusted (``auto_adjust=False``) yfinance fetch. No longer
    ``collect_history``'s default source (config#1865: superseded by
    ``_price_cache_close_history``, which reads the dividend-adjusted price_cache and
    gap-fills via ``_yfinance_close_history_dividend_adjusted``) — kept for direct callers/
    tests that want the pre-#1865 split-only basis explicitly."""
    return _yf_history(yf_symbols, period, trading_day=trading_day, is_fx=False)


def _yfinance_close_history_dividend_adjusted(
    yf_symbols: list[str], period: str = DEFAULT_HISTORY_PERIOD, *, trading_day: "str | date",
) -> dict[str, list[tuple[str, float]]]:
    """Dividend-adjusted (``auto_adjust=True``) yfinance fetch — same basis as
    ``reference/price_cache/`` (see ``collectors/prices.py``). Used by
    ``_price_cache_close_history`` to gap-fill symbols price_cache doesn't cover, so a
    published close_history series is never a split-only/dividend-adjusted chimera
    (config#1865)."""
    return _yf_history(yf_symbols, period, trading_day=trading_day, is_fx=False, auto_adjust=True)


def _period_to_timedelta(period: str) -> Any:
    """Best-effort ``"10y"``/``"5d"``/``"6mo"``-style yfinance period string → ``pd.Timedelta``.
    Unrecognized shapes fall back to the ``DEFAULT_HISTORY_PERIOD`` (10y) window rather than
    raising — a period-string typo should degrade to "trim less aggressively", never abort
    the price_cache read."""
    import pandas as pd

    try:
        if period.endswith("mo"):
            return pd.Timedelta(days=30 * int(period[:-2]))
        if period.endswith("y"):
            return pd.Timedelta(days=365 * int(period[:-1]))
        if period.endswith("d"):
            return pd.Timedelta(days=int(period[:-1]))
    except (ValueError, AttributeError):
        pass
    return pd.Timedelta(days=365 * 10)


# config#1865-followup (Brian ruling, 2026-07-15 triage): reference/price_cache/ only
# refreshes weekly (collectors/prices.py), so "the parquet exists" is NOT the same claim
# as "the parquet is current" — a covered symbol's cached bar can be several trading days
# stale relative to the daily-fresh yfinance fetch it replaced. Concrete regression this
# guards against: CRWD's cached snapshot was 4 trading days stale and missed a +12.58%
# earnings move, producing a -19.9pp security_performance diff with nothing to do with the
# dividend-adjustment basis change. A symbol whose latest cached bar is stale beyond this
# many trading days is treated as NOT covered by price_cache for this run and routed
# through the SAME yfinance gap-fill path as a genuine no-coverage symbol, rather than
# silently publishing a week-old price. Start conservative at 1 (tolerate the ordinary T+0/
# T+1 refresh-timing lag, nothing more); revisit only with an explicit written rationale.
PRICE_CACHE_MAX_STALE_TRADING_DAYS = 1


def _price_cache_close_series(
    s3_client: Any, bucket: str, yf_symbol: str, period: str, *, reference_day: date | None = None,
) -> list[tuple[str, float]] | None:
    """Read one symbol's dividend-adjusted close series from the price_cache parquet
    (``reference/price_cache/{ticker}.parquet`` — ``builders/_price_cache_writeboth.py``
    owns the read-prefix fallback chain), trimmed to ``period`` lookback. Returns ``None``
    when the parquet is absent in every active read prefix (genuine no-coverage — e.g. a
    foreign/OTC/fund symbol outside price_cache's SP1500-overlap universe), unreadable/
    malformed, OR when the cached snapshot's latest bar is more than
    ``PRICE_CACHE_MAX_STALE_TRADING_DAYS`` NYSE trading sessions behind ``reference_day``
    (config#1865-followup — see the constant's docstring for the CRWD regression this
    closes). All three cases route the caller to the yfinance gap-fill fallback rather than
    aborting the run or silently publishing a stale price (module posture: best-effort, one
    symbol's irregularity never blocks the rest). ``reference_day`` defaults to
    ``nousergon_lib.dates.last_closed_trading_day()`` — injectable for tests/determinism."""
    from botocore.exceptions import ClientError

    from builders._price_cache_writeboth import PRICE_CACHE_LEGACY_PREFIX, price_cache_read_prefixes
    from nousergon_lib.dates import is_fresh_in_trading_days, last_closed_trading_day, trading_days_stale
    from store.parquet_loader import load_parquet_from_s3

    df = None
    for prefix in price_cache_read_prefixes(PRICE_CACHE_LEGACY_PREFIX):
        key = f"{prefix}{yf_symbol}.parquet"
        try:
            df = load_parquet_from_s3(s3_client, bucket, key)
            break
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404"):
                continue
            logger.warning("[metron_market_data] price_cache read failed for %s (%s): %s", yf_symbol, key, exc)
            return None
        except Exception as e:
            logger.warning("[metron_market_data] price_cache parse failed for %s (%s): %s", yf_symbol, key, e)
            return None

    if df is None or df.empty or "Close" not in df.columns:
        return None

    import pandas as pd

    # alpha-engine-config-I10893: the lookback window is anchored on the run's
    # trading day, not wall-clock now, and bars dated after it are out of the
    # window — a price_cache parquet refreshed on D+1 must not leak D+1 into a
    # close_history series published for D.
    ref_day = reference_day or last_closed_trading_day()
    ref_ts = pd.Timestamp(ref_day)
    cutoff = ref_ts - _period_to_timedelta(period)
    idx = pd.to_datetime(df.index)
    trimmed = df.loc[(idx >= cutoff) & (idx.normalize() <= ref_ts), "Close"].dropna()
    if trimmed.empty:
        return None

    latest_date = trimmed.index.max().date()
    if not is_fresh_in_trading_days(latest_date, ref_day, max_stale=PRICE_CACHE_MAX_STALE_TRADING_DAYS):
        logger.info(
            "[metron_market_data] price_cache stale for %s: latest cached bar %s is %d "
            "trading day(s) behind %s (max=%d) — routing to yfinance gap-fill instead of "
            "publishing a stale snapshot",
            yf_symbol, latest_date.isoformat(), trading_days_stale(latest_date, ref_day),
            ref_day.isoformat(), PRICE_CACHE_MAX_STALE_TRADING_DAYS,
        )
        return None

    return [(d.date().isoformat(), round(float(c), 6)) for d, c in trimmed.items()]


def _price_cache_close_history(
    s3_client: Any, bucket: str, period: str = DEFAULT_HISTORY_PERIOD, *, reference_day: date | None = None,
) -> "CloseHistorySource":
    """Build ``collect_history``'s default ``close_history_source`` (config#1865): prefer
    the already-refreshed ``reference/price_cache/`` parquet (``collectors/prices.py``'s
    weekly ~903-symbol SP1500-overlap refresh) over an independent yfinance fetch, cutting
    the duplicate yfinance fan-out ``collect_history`` used to make for every symbol
    price_cache already covers. yfinance is only called for the gap: symbols price_cache
    doesn't carry at all, AND (config#1865-followup) symbols price_cache carries but whose
    cached bar has gone stale (see ``PRICE_CACHE_MAX_STALE_TRADING_DAYS``) — both are
    "not usably covered this run" and share one fallback path.

    Basis change (Operator decision 2026-07-08, config#1865, resolving the ask in
    https://github.com/nousergon/alpha-engine-config/issues/1865#issuecomment-4912376677):
    price_cache is fetched ``auto_adjust=True`` (dividend-adjusted Close). Pre-#1865,
    close_history was independently fetched ``auto_adjust=False`` (split-adjusted only,
    NOT dividend-adjusted — see the now-superseded ``_yfinance_close_history``). Sourcing
    from price_cache means close_history is now dividend-adjusted — a deliberate,
    documented basis change, not a silent one: downstream consumers (security_performance /
    risk / attribution) will see return/YTD/volatility/drawdown figures shift on
    dividend-paying names. The gap-fill fallback uses
    ``_yfinance_close_history_dividend_adjusted`` (``auto_adjust=True``) — the SAME basis —
    so a published close_history series is never a split-only/dividend-adjusted chimera.

    Staleness fallback (config#1865-followup, Brian ruling 2026-07-15): price_cache's
    weekly refresh means a "covered" symbol can silently carry up to a week-old close —
    unlike the daily-fresh yfinance fetch it replaced. Every symbol's cached bar is checked
    against ``reference_day`` (defaults to ``nousergon_lib.dates.last_closed_trading_day()``,
    computed once per call so every symbol in the run is judged against the same session —
    injectable for tests) and routed to the yfinance gap-fill fallback when stale beyond
    ``PRICE_CACHE_MAX_STALE_TRADING_DAYS`` trading days, rather than accepting a stale
    price_cache value with no signal that it happened."""
    from nousergon_lib.dates import last_closed_trading_day

    ref_day = reference_day or last_closed_trading_day()

    def _source(yf_symbols: list[str]) -> dict[str, list[tuple[str, float]]]:
        from_cache: dict[str, list[tuple[str, float]]] = {}
        gaps: list[str] = []
        for sym in yf_symbols:
            series = _price_cache_close_series(s3_client, bucket, sym, period, reference_day=ref_day)
            if series:
                from_cache[sym] = series
            else:
                gaps.append(sym)
        gap_filled = (
            _yfinance_close_history_dividend_adjusted(gaps, period, trading_day=ref_day) if gaps else {}
        )
        logger.info(
            "[metron_market_data] close_history: %d/%d symbols from price_cache, "
            "%d yfinance gap-fill (dividend-adjusted basis, config#1865; includes "
            "staleness-triggered fallback beyond %d trading day(s), config#1865-followup)",
            len(from_cache), len(yf_symbols), len(gap_filled), PRICE_CACHE_MAX_STALE_TRADING_DAYS,
        )
        return {**from_cache, **gap_filled}

    return _source


def _yfinance_fx_history(
    currencies: list[str], period: str = DEFAULT_HISTORY_PERIOD, *, trading_day: "str | date",
) -> dict[str, list[tuple[str, float]]]:
    return _yf_history(currencies, period, trading_day=trading_day, is_fx=True)


@_yf_quiet
def _yfinance_classification(yf_symbols: list[str]) -> tuple[dict[str, str], dict[str, str]]:
    """Canonical GICS sector AND country-of-domicile per held symbol from a SINGLE
    ``yf.Ticker(sym).info`` pass (``info['sector']`` + ``info['country']``) — country is
    a zero-extra-API-cost addition to the existing sector fetch. Returns
    ``(sectors, countries)``. Fail-soft per symbol: an unclassifiable symbol is omitted
    from the respective map (Metron shows a coverage gap, never a guessed value)."""
    try:
        import yfinance as yf
    except ImportError:  # pragma: no cover
        return {}, {}
    sectors: dict[str, str] = {}
    countries: dict[str, str] = {}
    for sym in yf_symbols:
        try:
            info = yahoo_info(sym, yf_module=yf)
            sector = info.get("sector")
            if sector:
                sectors[sym] = str(sector)
            country = info.get("country")
            if country:
                countries[sym] = str(country)
        except YahooAuthError:
            raise  # the session is gone for every symbol: fail the unit (I11578)
        except Exception as e:
            logger.warning("[metron_market_data] classification fetch failed for %s: %s", sym, e)
    logger.info("[metron_market_data] sectors: %d/%d classified, countries: %d/%d domiciled",
                len(sectors), len(yf_symbols), len(countries), len(yf_symbols))
    _log_yf_coverage("sectors", yf_symbols, sectors, floor=METRON_YF_COVERAGE_FLOOR)
    _log_yf_coverage("countries", yf_symbols, countries)
    return sectors, countries


@_yf_quiet
def _yfinance_spy_weights() -> dict[str, float]:
    """SPY's live GICS sector weights (canonical label → fraction) via
    ``funds_data.sector_weightings`` (snake_case → canonical). ``{}`` on failure."""
    try:
        import yfinance as yf
    except ImportError:  # pragma: no cover
        return {}
    try:
        raw = call_yahoo(
            lambda: yf.Ticker(BENCHMARK).funds_data.sector_weightings or {},
            label=f"funds_data[{BENCHMARK}]",
        )
    except YahooAuthError:
        raise
    except Exception as e:
        logger.warning("[metron_market_data] SPY sector weights fetch failed: %s", e)
        return {}
    return {_FUNDS_SECTOR_KEY[k]: float(v) for k, v in raw.items() if k in _FUNDS_SECTOR_KEY}


def _run_date_anchor(run_date: str) -> date:
    """The run date as a ``date``, for the windowed sources.

    RAISES on an unparseable run date rather than falling back to the wall
    clock (alpha-engine-config-I11216). A fallback here would restore exactly
    the defect this function exists to remove, and would do it silently, on the
    one path where the caller believed it had pinned the day. `run_date`
    reaches this only from `default_run_date()` or an explicit `--date`, both
    of which are already ISO.
    """
    return date.fromisoformat(run_date)


@_yf_quiet
def _yfinance_earnings(yf_symbols: list[str], as_of: date) -> dict[str, str]:
    """Next earnings date ON OR AFTER ``as_of``, per held symbol, via yfinance →
    ``{yf_symbol: date_iso}``. Fail-soft: no resolvable date → omitted.

    ``as_of`` is the RUN DATE and is never the wall clock
    (alpha-engine-config-I11216). "Upcoming" is relative to the day being
    collected: replaying 2026-09-18 on 2026-09-20 with `utcnow()` dropped the
    15 symbols that reported on 09-18/09-19 -- ANF, CRM, CRUS, DECK, DOCS,
    DOCU, DUOL, HL, NBIX, PBF, QLYS, SMCI, TOELY, UAL, VEEV -- from an artifact
    still stamped `as_of: 2026-09-18`.
    """
    try:
        import pandas as pd
        import yfinance as yf
    except ImportError:  # pragma: no cover
        return {}
    anchor = pd.Timestamp(as_of)
    out: dict[str, str] = {}
    for sym in yf_symbols:
        try:
            df = call_yahoo(
                lambda: yf.Ticker(sym).get_earnings_dates(limit=8),
                label=f"earnings[{sym}]", is_empty=lambda d: d is None or d.empty,
            )
            if df is None or df.empty:
                continue
            idx = pd.to_datetime(df.index)
            future = sorted(d for d in idx.tz_localize(None) if d >= anchor)
            if future:
                out[sym] = future[0].date().isoformat()
        except YahooAuthError:
            raise
        except Exception as e:
            logger.warning("[metron_market_data] earnings fetch failed for %s: %s", sym, e)
    logger.info("[metron_market_data] earnings: %d/%d dated", len(out), len(yf_symbols))
    _log_yf_coverage("earnings", yf_symbols, out, floor=METRON_YF_COVERAGE_FLOOR)
    return out


@_yf_quiet
def _yfinance_fundamentals(yf_symbols: list[str]) -> dict[str, dict]:
    """Tearsheet fundamentals per held symbol via ``yf.Ticker(sym).info`` →
    ``{yf_symbol: {info_key: value}}`` over ``FUNDAMENTALS_INFO_KEYS``.

    Values pass through exactly as yfinance returns them (units documented at the
    consumer; no producer-side conversion = no fabricated units). Fail-soft per
    symbol; a symbol with no resolvable info is omitted (coverage gap, not zeros).
    """
    try:
        import yfinance as yf
    except ImportError:  # pragma: no cover
        return {}
    out: dict[str, dict] = {}
    for sym in yf_symbols:
        try:
            info = yahoo_info(sym, yf_module=yf)
        except YahooAuthError:
            raise
        except Exception as e:
            logger.warning("[metron_market_data] fundamentals fetch failed for %s: %s", sym, e)
            continue
        fields = {k: info[k] for k in FUNDAMENTALS_INFO_KEYS if info.get(k) is not None}
        if fields:
            out[sym] = fields
    logger.info("[metron_market_data] fundamentals: %d/%d symbols covered", len(out), len(yf_symbols))
    _log_yf_coverage("fundamentals", yf_symbols, out, floor=METRON_YF_COVERAGE_FLOOR)
    return out


# Consensus-rating ladder → a signed numeric score in [-1, +1] so the consumer can
# average / band it without re-deriving the ordering. strongBuy=+1 … strongSell=-1.
_RATING_SCORE = {
    "strongBuy": 1.0, "buy": 0.5, "hold": 0.0, "sell": -0.5, "strongSell": -1.0,
}


@_yf_quiet
def _yfinance_analyst(yf_symbols: list[str]) -> dict[str, dict]:
    """Consensus research per held symbol via the canonical free analyst adapter(s)
    → ``{yf_symbol: {consensus_rating, rating_score, mean_target, median_target,
    num_analysts}}``.

    FREE sources only: ``YfinanceAnalystAdapter`` (recommendationKey + target
    mean/median + #analysts) is primary; if ``FINNHUB_API_KEY`` is set, the
    ``FinnhubAnalystAdapter`` rating buckets backfill a missing consensus_rating
    (Finnhub's price target is paid-tier, so targets stay from yfinance). Forward
    consensus EPS/revenue estimates are a PAID feed and are intentionally NOT
    fetched here. Fail-soft per symbol; a symbol with no resolvable snapshot is
    omitted (coverage gap, not zeros)."""
    from collectors.analyst_sources import YfinanceAnalystAdapter
    from nousergon_lib.secrets import get_secret  # secrets via the lib, never os.environ
    # (nousergon_lib, not nousergon_lib: this repo pins a pre-rename lib (<0.60.0)
    # where only the nousergon_lib name exists — matches finnhub_client.py.)

    yf_adapter = YfinanceAnalystAdapter()
    finnhub_adapter = None
    if get_secret("FINNHUB_API_KEY", required=False, default=""):
        try:
            from collectors.analyst_sources import FinnhubAnalystAdapter
            finnhub_adapter = FinnhubAnalystAdapter()
        except Exception as e:  # pragma: no cover - optional backfill
            logger.warning("[metron_market_data] Finnhub analyst adapter unavailable: %s", e)

    out: dict[str, dict] = {}
    for sym in yf_symbols:
        snap = yf_adapter.fetch(sym)
        rating = snap.consensus_rating if snap else None
        # Finnhub backfills ONLY a missing rating (targets stay from yfinance).
        if rating is None and finnhub_adapter is not None:
            fh = finnhub_adapter.fetch(sym)
            if fh is not None and fh.consensus_rating is not None:
                rating = fh.consensus_rating
                if snap is None:
                    snap = fh
        if snap is None:
            continue
        fields = {
            "consensus_rating": rating,
            "rating_score": _RATING_SCORE.get(rating) if rating else None,
            "mean_target": snap.mean_target,
            "median_target": snap.median_target,
            "num_analysts": snap.num_analysts,
        }
        # Omit a symbol that resolved to an empty snapshot (all None) — coverage gap.
        if any(v is not None for v in fields.values()):
            out[sym] = {k: v for k, v in fields.items() if v is not None}
    logger.info("[metron_market_data] analyst: %d/%d symbols covered", len(out), len(yf_symbols))
    _log_yf_coverage("analyst", yf_symbols, out, floor=METRON_YF_COVERAGE_FLOOR)
    return out


@_yf_quiet
def _yfinance_intraday(yf_symbols: list[str]) -> dict[str, dict]:
    """Latest (~15-min delayed) quote + session context per symbol, one batched
    2-day daily-bar download → ``{yf_symbol: quote}`` where quote =
    ``{last, open, prev_close, session_date, prev_session_date}``.

    During a symbol's session the latest daily bar's Close IS the delayed last
    price; outside it (e.g. a HK listing during US RTH) it is that exchange's
    last completed session — ``session_date`` lets the consumer tell which.
    Fail-soft per symbol; a symbol with no two valid bars is omitted.
    """
    try:
        import pandas as pd
        import yfinance as yf
    except ImportError:  # pragma: no cover
        logger.warning("[metron_market_data] yfinance/pandas unavailable for intraday")
        return {}
    out: dict[str, dict] = {}
    batches = [yf_symbols[i:i + _YFINANCE_BATCH_SIZE] for i in range(0, len(yf_symbols), _YFINANCE_BATCH_SIZE)]
    for i, batch in enumerate(batches):
        if i > 0:
            time.sleep(_YFINANCE_BATCH_DELAY)
        try:
            raw = yf.download(
                tickers=batch[0] if len(batch) == 1 else batch,
                period="5d", interval="1d", auto_adjust=False,
                progress=False, group_by="ticker", threads=True,
            )
            is_multi = isinstance(raw.columns, pd.MultiIndex)
            for sym in batch:
                try:
                    df = (raw[sym] if is_multi else raw).copy()
                    df.index = pd.to_datetime(df.index)
                    df = df.dropna(subset=["Close"])
                    if len(df) < 2:
                        continue  # need prior close + current session — no fabrication
                    cur, prev = df.iloc[-1], df.iloc[-2]
                    out[sym] = {
                        "last": round(float(cur["Close"]), 4),
                        "open": round(float(cur["Open"]), 4),
                        "prev_close": round(float(prev["Close"]), 4),
                        "session_date": df.index[-1].date().isoformat(),
                        "prev_session_date": df.index[-2].date().isoformat(),
                    }
                except Exception as e:
                    logger.warning("[metron_market_data] intraday extract failed for %s: %s", sym, e)
        except Exception as e:
            logger.warning("[metron_market_data] yfinance intraday batch failed: %s", e)
    logger.info("[metron_market_data] intraday: %d/%d symbols quoted", len(out), len(yf_symbols))
    _log_yf_coverage("intraday", yf_symbols, out)
    return out


#: Cap on the error-body prefix a non-JSON FRED response may log
#: (alpha-engine-config-I12547). This repo is public: a prefix is printed only
#: for an HTML or plain-text body (a vendor error page), never for a body that
#: could carry series data, and never with the API key in it.
FRED_ERROR_BODY_PREFIX_CHARS = 200
_FRED_PREFIX_CONTENT_TYPES = ("text/html", "text/plain")


class FredNonJsonResponse(ValueError):
    """A FRED endpoint answered with a body that does not decode as JSON."""


def _fred_response_diagnostics(resp: Any, raw: bytes, api_key: str) -> str:
    """Status, content-type, length and (for an error page only) a short,
    key-redacted body prefix — what the operator needs to tell an outage page
    from a throttle from a truncated payload. Never the request URL."""
    import re

    status = getattr(resp, "status", None)
    if status is None and callable(getattr(resp, "getcode", None)):
        status = resp.getcode()
    headers = getattr(resp, "headers", None)
    content_type = (headers.get("Content-Type") if headers is not None else None) or ""
    detail = f"status={status} content-type={content_type or 'unknown'!r} length={len(raw)}"
    if content_type.split(";")[0].strip().lower() not in _FRED_PREFIX_CONTENT_TYPES:
        # JSON-, XML- or untyped: a partial body could be vendor data, so
        # nothing of its content is logged.
        return detail
    text = raw[: FRED_ERROR_BODY_PREFIX_CHARS * 4].decode("utf-8", errors="replace")
    if api_key:
        text = text.replace(api_key, "<redacted>")
    text = re.sub(r"(api_key=)[^&\s\"'<>]+", r"\1<redacted>", text, flags=re.IGNORECASE)
    text = " ".join(text.split())[:FRED_ERROR_BODY_PREFIX_CHARS]
    return f"{detail} body_prefix={text!r}"


def _fred_json(resp: Any, api_key: str) -> dict:
    """Decode a FRED response body; a non-JSON body raises
    :class:`FredNonJsonResponse` carrying :func:`_fred_response_diagnostics`
    instead of a bare ``Expecting value: line 1 column 1 (char 0)``."""
    raw = resp.read()
    try:
        return json.loads(raw.decode())
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise FredNonJsonResponse(
            f"non-JSON response ({e}): {_fred_response_diagnostics(resp, raw, api_key)}"
        ) from e


def _fred_series_history(series_ids: list[str], as_of: date, api_key: str, *, lookback_years: int = 2) -> dict[str, list[tuple[str, float]]]:
    """~``lookback_years`` of daily/monthly observations per FRED series id →
    ``{series_id: [(date, value), …]}`` ascending. stdlib urllib; fail-soft per series."""
    if not api_key:
        logger.warning("[metron_market_data] FRED_API_KEY unset — skipping macro")
        return {}
    import urllib.parse
    import urllib.request
    from datetime import date as _date
    # The observation window is anchored to the RUN DATE, never the wall clock
    # (alpha-engine-config-I11216): `observation_start` two years before
    # `utcnow()` slides by the replay lag, which is why every FRED series came
    # back one observation short when 2026-09-18 was replayed on 2026-09-20
    # (`$.series.DGS10: length 498 live vs 497 shadow`).
    today = as_of
    try:
        start = today.replace(year=today.year - lookback_years).isoformat()
    except ValueError:  # Feb 29
        start = today.replace(year=today.year - lookback_years, day=28).isoformat()
    out: dict[str, list[tuple[str, float]]] = {}
    for sid in series_ids:
        params = urllib.parse.urlencode({"series_id": sid, "api_key": api_key, "file_type": "json",
                                         "sort_order": "asc", "observation_start": start})
        try:
            with urllib.request.urlopen(f"https://api.stlouisfed.org/fred/series/observations?{params}", timeout=15) as resp:
                payload = _fred_json(resp, api_key)
        except Exception as e:
            logger.warning("[metron_market_data] FRED fetch failed for %s: %s", sid, e)
            continue
        obs: list[tuple[str, float]] = []
        for row in payload.get("observations", []):
            raw = row.get("value")
            if raw in (None, "", "."):  # FRED's missing-value marker
                continue
            try:
                _date.fromisoformat(row["date"])
                obs.append((row["date"], float(raw)))
            except (ValueError, KeyError):
                continue
        if obs:
            out[sid] = obs
    logger.info("[metron_market_data] macro: %d/%d series fetched", len(out), len(series_ids))
    return out


# ── S3 write (the single put-object site for this file) ──────────────────────


def _write_json(
    s3_client: Any, bucket: str, key: str, obj: dict, *, if_match: str | None = None,
) -> None:
    """Write ``obj`` as compact JSON to ``s3://bucket/key``. The ONE put_object site in
    this module — every artifact (dated + latest) routes through here, so the
    artifact-registry coverage guard pins a single count. ``if_match`` makes the write
    conditional on the object's current ETag (``scripts/restore_close_history_bars.py``
    refuses to overwrite a publish that landed after it read)."""
    extra = {"IfMatch": if_match} if if_match else {}
    s3_client.put_object(
        Bucket=bucket, Key=key,
        Body=json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("utf-8"),
        ContentType="application/json",
        **extra,
    )


def _read_json(s3_client: Any, bucket: str, key: str) -> dict | None:
    """Read+parse ``s3://bucket/key`` → dict, or ``None`` on any miss (NoSuchKey, parse
    error, no creds). Fail-soft so a derived collector (technicals reads back close_history;
    medians reads back the universe) degrades to a coverage gap rather than aborting."""
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        return json.loads(obj["Body"].read())
    except Exception:
        return None


# ── Orchestration ────────────────────────────────────────────────────────────


def collect(
    *,
    bucket: str = DEFAULT_BUCKET,
    run_date: str | None = None,
    dry_run: bool = False,
    s3_client: Any = None,
    close_source: CloseSource | None = None,
    fx_source: FxSource | None = None,
) -> dict:
    """Read Metron's held universe → fetch EOD closes + FX → write the two artifacts
    (dated + ``latest``). Returns a status dict. ``close_source``/``fx_source`` inject
    fetchers for tests; ``s3_client`` injects a fake S3."""
    if run_date is None:
        from dates import default_run_date  # config#1014: trading-day axis

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")

    holdings, currencies = load_metron_universe(bucket, s3_client)
    if not holdings:
        return {"status": "skipped", "reason": "empty metron universe", "universe": 0}

    ccy_by_yf: dict[str, str] = {h["yf_symbol"]: h["currency"] for h in holdings}
    yf_symbols = sorted(ccy_by_yf)

    fetch_closes = close_source or (lambda syms: _yfinance_closes(syms, trading_day=run_date))
    fetch_fx = fx_source or (lambda ccys: _yfinance_fx(ccys, trading_day=run_date))
    priced = fetch_closes(yf_symbols)
    rates = fetch_fx(currencies)
    # alpha-engine-config-I10893 write-site guard: a closes artifact keyed on
    # run_date must not carry a later session's bar. Raises, never trims.
    from dates import assert_no_bar_after

    assert_no_bar_after(
        [bar_date for _close, bar_date in priced.values()], run_date,
        artifact=f"{CLOSES_PREFIX}{run_date}.json",
    )

    stale = _log_stale_bars("closes", {yf: bd for yf, (_c, bd) in priced.items()}, run_date)
    closes = {
        yf: {"close": close, "currency": ccy_by_yf.get(yf, "USD"), "bar_date": bar_date}
        for yf, (close, bar_date) in sorted(priced.items())
    }
    closes_artifact = {
        "schema_version": CLOSES_SCHEMA_VERSION, "as_of": run_date,
        "source": "alpha-engine-data", "closes": closes,
    }
    fx_artifact = {
        "schema_version": FX_SCHEMA_VERSION, "as_of": run_date,
        "base": BASE_CURRENCY, "rates": dict(sorted(rates.items())),
    }

    closes_key = f"{CLOSES_PREFIX}{run_date}.json"
    fx_key = f"{FX_PREFIX}{run_date}.json"
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN: %d closes, %d fx (not written)", len(closes), len(rates))
        return {"status": "ok_dry_run", "universe": len(holdings),
                "closes": len(closes), "fx": len(rates), "stale_bars": stale}

    try:
        _write_json(s3_client, bucket, closes_key, closes_artifact)
        _write_json(s3_client, bucket, f"{CLOSES_PREFIX}latest.json", closes_artifact)
        _write_json(s3_client, bucket, fx_key, fx_artifact)
        _write_json(s3_client, bucket, f"{FX_PREFIX}latest.json", fx_artifact)
    except Exception as e:  # fail loud to the phase registry — never a silent producer
        logger.error("[metron_market_data] artifact write failed: %s", e)
        graded = _grade_cardinality(
            s3_client, bucket, run_date,
            denominator=yf_symbols, covered=(), closes_key=closes_key,
            write_failure=f"{type(e).__name__}: {e}",
        )
        graded["guards"].append(_grade_spine_window(s3_client, bucket, run_date, denominator=yf_symbols))
        return {
            "status": "error", "error": str(e),
            # The failure path emits the same telemetry as the success path,
            # except the completion claim (`observability-policy` §3.1): the
            # trading day still gets a completeness document, graded
            # UNMEASURABLE, so the board reads red rather than absent.
            **graded,
        }

    logger.info("[metron_market_data] wrote %d closes + %d fx → s3://%s/%s{,latest}",
                len(closes), len(rates), bucket, CLOSES_PREFIX)
    graded = _grade_cardinality(
        s3_client, bucket, run_date,
        denominator=yf_symbols, covered=closes.keys(), closes_key=closes_key,
    )
    spine = _grade_spine_window(s3_client, bucket, run_date, denominator=yf_symbols)
    graded["guards"].append(spine)
    result = {
        "status": "ok", "universe": len(holdings),
        "closes": len(closes), "fx": len(rates), "stale_bars": stale,
        "closes_key": closes_key, "fx_key": fx_key,
        **graded,
    }
    # ENFORCE (alpha-engine-config-I10780): a window verdict other than `ok` —
    # `unmeasurable` included, since a guard that could not look did not pass —
    # makes THIS unit's run degraded, never the process's. `_phase_collect`
    # files the manifest as `failed` naming the window and withholds the `ok`
    # marker; the EOD exit code, the ArcticDB append and EODReconcile do not
    # move (the codified blast radius in data_gate/guard_promotion.py).
    if expectations.SPINE_WINDOW_GUARD.enforcing and spine["verdict"] != "ok":
        result["status"] = "degraded"
        result["detail"] = f"{spine['guard']} {spine['verdict']} (ENFORCE): {spine['detail']}"
    return result


#: D20's declared completeness floor, from
#: ``registry.d/units/D20-metron-eod-closes-fx.yaml``'s ``completeness.floor``.
#: Mirrored as a constant rather than loaded from the descriptor at runtime so
#: the EOD collector does not take a dependency on the gate's YAML loader on the
#: box; ``tests/test_d20_cardinality_wiring.py`` asserts the two are equal, so
#: the mirror cannot drift silently.
D20_COMPLETENESS_FLOOR = 1.0


def _grade_cardinality(
    s3_client: Any,
    bucket: str,
    run_date: str,
    *,
    denominator: Iterable[str],
    covered: Iterable[str],
    closes_key: str | None,
    write_failure: str | None = None,
) -> dict:
    """Grade D20's published coverage and publish the completeness metric.

    `alpha-engine-config-I10827`, wiring the guard built by
    `alpha-engine-config-I10780` (P-13) into the call site it was built for.

    Two artifacts come out of one reading, on purpose:

    * the verdict rides on THIS run's manifest (returned here under ``guards``,
      folded on by ``weekly_collector._record_phase_lineage``), which is where a
      diagnosis of one execution starts; and
    * ``data_collection/metrics/eod_completeness/{trading_day}.json``, a fixed
      address per trading day, which is what the ladder's
      ``data.D20.completeness`` clause reads — the gate cannot discover a run id
      first.

    **Written on EVERY scheduled execution, including the one whose write
    failed.** A guard that records only when the happy path is reached is
    indistinguishable from a guard that stopped running (`principles.md` §2.7),
    and a trading day with no metric document must render red rather than
    absent. A failed write is graded `unmeasurable`: the run published nothing,
    so there is no coverage to measure — which is not the same claim as
    coverage of zero.

    OBSERVE mode (`sf-pipeline-policy` §7a): the verdict is logged at ERROR and
    rides on the manifest and the board; no exit code moves. The promotion
    criterion lives on ``expectations.CARDINALITY_GUARD``.
    """
    if write_failure is not None:
        reading = expectations.CardinalityReading(
            "unmeasurable",
            f"D20 published nothing this run — the artifact write failed ({write_failure}), so "
            "there is no coverage to grade. UNMEASURABLE, not zero coverage.",
            key=closes_key,
            baseline=D20_COMPLETENESS_FLOOR,
        )
    else:
        reading = expectations.check_cardinality(
            unit_id="D20",
            denominator_symbols=denominator,
            covered_symbols=covered,
            floor=D20_COMPLETENESS_FLOOR,
        )
    expectations.report(reading, unit_id="D20", staging=expectations.CARDINALITY_GUARD)

    metric = expectations.cardinality_metric(
        "D20", reading, source_path="collectors/metron_market_data.py::collect",
    )
    try:
        expectations.publish_completeness_metric(s3_client, bucket, run_date, metric)
    except Exception as exc:  # noqa: BLE001 -- see the two-line rationale below
        # DELIBERATE swallow. (a) Failure mode: the completeness METRIC's own
        # PUT failing. (b) The primary deliverable survives — the closes and FX
        # artifacts are already durable above, and the verdict still reaches
        # this run's manifest through the returned `guards` entry. (c) Recording
        # surface: this ERROR line, plus the absent
        # data_collection/metrics/eod_completeness/{day}.json, which the
        # `data.D20.completeness` clause reads as UNMET with the key named.
        # Raising here would turn a metric-write blip into a failed EOD run,
        # which inverts the rule that a measurement never gates the thing it
        # measures.
        logger.error(
            "[metron_market_data] completeness metric PUT failed for %s (%s: %s) — the closes "
            "are written and the verdict is on this run's manifest; data.D20.completeness will "
            "read UNMET for this trading day",
            run_date, type(exc).__name__, exc,
        )

    return {
        "guards": [
            {
                "guard": expectations.CARDINALITY_GUARD.name,
                "mode": expectations.CARDINALITY_GUARD.mode.value,
                "verdict": reading.verdict,
                "detail": reading.detail[:2000],
                "key": reading.key,
                "value": reading.value,
                "baseline": reading.baseline,
            }
        ],
        "metrics": [metric],
    }


#: PROPOSED, not ratified — threshold values are Brian's (alpha-engine-config-I10780).
#: How many trading sessions, ending at the run's own, the spine-window reading
#: grades on every EOD run. Five (one trading week) means a session the EOD run
#: never published is named on each of the next four runs, not only the next one.
D20_SPINE_WINDOW_SESSIONS = 5

#: PROPOSED, not ratified — threshold values are Brian's (alpha-engine-config-I10780).
#: The oldest bar, in trading sessions behind the graded session, that still counts
#: a symbol as covered for that session. Measured 2026-10-05 over the 42 published
#: spines 2026-08-03..2026-10-02 (3,024 symbol-days): lag 0 on 2,833, lag 1 on 182,
#: lag 2 on 9. Every lag-1 row is structural — mutual-fund NAVs (FNILX, FTIHX, FZILX,
#: VMFXX) strike after the 18:15 ET fetch, and the SGX/HKEX listings (D05.SI,
#: 1299.HK) did until 2026-09-03 — so 0 would hold the reading red every day on
#: instruments that cannot do better, while 1 still names each lag-2 day.
D20_MAX_BAR_LAG_SESSIONS = 1

#: The lag class for mutual funds: their oldest bar that still counts as covered.
#: A fund strikes one NAV after the close and the vendor often lands it late, so
#: lag 1 is its normal state and lag 2 happens occasionally (2026-12-23: three
#: funds' 12-22 NAV absent at the fetch, lag 2, D20 degraded; 12-24: lag 1). Two
#: still names a fund whose NAV is a full session overdue.
D20_MUTUAL_FUND_MAX_BAR_LAG_SESSIONS = 2

#: A US mutual fund by its symbol, the Nasdaq Fund Network convention: five
#: letters, the fifth an ``X`` (FNILX, VMFXX). No listed security takes that
#: form, and an exchange-suffixed listing (``1299.HK``) cannot match.
_MUTUAL_FUND_SYMBOL = re.compile(r"^[A-Z]{4}X$")


def d20_max_bar_lag(yf_symbol: str) -> int:
    """The bar-lag limit for ``yf_symbol``'s class: mutual funds get their own."""
    if _MUTUAL_FUND_SYMBOL.match(yf_symbol):
        return D20_MUTUAL_FUND_MAX_BAR_LAG_SESSIONS
    return D20_MAX_BAR_LAG_SESSIONS


def _grade_spine_window(
    s3_client: Any, bucket: str, run_date: str, *, denominator: Iterable[str],
) -> dict:
    """D20's spine-window reading, as one manifest guard entry (`alpha-engine-config-I10780`).

    Reads BACK the last :data:`D20_SPINE_WINDOW_SESSIONS` published
    ``market_data/eod_closes/{session}.json`` documents — this run's included, so
    the reading is of what a consumer will read, not of what this process meant
    to write — and grades them with ``validators/expectations.py::check_spine_window``:
    a missing, empty or misdated session, and a symbol whose bar is older than
    :data:`D20_MAX_BAR_LAG_SESSIONS` (mutual funds:
    :data:`D20_MUTUAL_FUND_MAX_BAR_LAG_SESSIONS`), are each named. Runs on the failure path
    too, so a run whose write failed still records which sessions the spine has.

    Staged on ``expectations.SPINE_WINDOW_GUARD`` (`sf-pipeline-policy` §7a),
    ENFORCE since alpha-engine-config-I10780: logged at ERROR when not clean and
    filed on the run manifest. This function still NEVER raises — a failure to
    read is graded ``unmeasurable`` — and the enforcement is :func:`collect`
    turning a non-``ok`` verdict into a ``degraded`` run; the write-failure path
    is already ``error`` and is left as it is.
    """
    staging = expectations.SPINE_WINDOW_GUARD
    try:
        from nousergon_lib.dates import previous_trading_day, trading_days_stale

        sessions = [run_date]
        day = date.fromisoformat(run_date)
        for _ in range(D20_SPINE_WINDOW_SESSIONS - 1):
            day = previous_trading_day(day)
            sessions.append(day.isoformat())
        documents = expectations.read_spine_window(s3_client, bucket, sessions, prefix=CLOSES_PREFIX)
        reading = expectations.check_spine_window(
            unit_id="D20",
            session=run_date,
            documents=documents,
            denominator_symbols=denominator,
            max_bar_lag_sessions=D20_MAX_BAR_LAG_SESSIONS,
            max_bar_lag_for=d20_max_bar_lag,
            bar_lag=lambda bar, session: trading_days_stale(date.fromisoformat(bar), session),
            floor=D20_COMPLETENESS_FLOOR,
        )
    except Exception as exc:  # noqa: BLE001 -- see the rationale below
        # DELIBERATE catch-all. (a) Failure mode: the window could not be read or
        # graded (S3 error, unparseable document, calendar or contract load
        # failure). (b) The closes are already written; this is a measurement of
        # them and must not fail the EOD run. (c) Recording surface: the
        # `unmeasurable` verdict below, logged at ERROR by `report` and filed on
        # this run's manifest — never a pass.
        reading = expectations.GuardReading(
            "unmeasurable",
            f"D20 spine window could not be graded for {run_date}: {type(exc).__name__}: {exc}",
            baseline=D20_COMPLETENESS_FLOOR,
        )
    expectations.report(reading, unit_id="D20", staging=staging)
    return {
        "guard": staging.name,
        "mode": staging.mode.value,
        "verdict": reading.verdict,
        "detail": reading.detail[:2000],
        "key": f"{CLOSES_PREFIX}{run_date}.json",
        "value": reading.value,
        "baseline": reading.baseline,
    }


# ── Interior-bar carry-forward (alpha-engine-config-I11556) ──────────────────
#
# ``collect_history`` rebuilds every series from its sources on each run. A bar the
# previous run published is therefore dropped the day a source stops answering it.
# On 2026-09-22 yfinance's store lost that session for ~860 names; price_cache
# heals its own interior holes (alpha-engine-config-I11553), but the 24 symbols
# that reach this artifact only through the yfinance gap-fill (VOO, ASML, MELI, …)
# had no source that still carried the bar, so the live consolidated.json lost it.
# The fix: a session the previous publish carried STRICTLY INSIDE the fresh
# series, and the fresh series omits, is carried forward from that publish.

#: Max relative disagreement between the basis factor measured on the fresh bar
#: before a carried session and the one measured on the fresh bar after it. The
#: same tolerance, for the same reason, as the price-cache hole fill
#: (``collectors/price_cache_holes.py``, alpha-engine-config-I11553): wider than
#: rounding noise, narrower than any dividend worth correcting.
CARRY_FACTOR_AGREEMENT = 1e-3


def _coerce_series(raw: Any) -> dict[str, float] | None:
    """``[[date, close], …]`` → ``{date: close}``; ``None`` when any row is malformed."""
    try:
        out = {str(d)[:10]: float(c) for d, c in raw}
    except (TypeError, ValueError):
        return None
    return out


def _is_session(day: str) -> bool:
    from nousergon_lib.dates import is_trading_day

    try:
        return is_trading_day(date.fromisoformat(day))
    except ValueError:
        return False


def carry_forward_interior_bars(
    fresh: dict[str, list[tuple[str, float]]],
    previous: dict[str, Any],
    *,
    tolerance: float = CARRY_FACTOR_AGREEMENT,
) -> tuple[dict[str, list[tuple[str, float]]], list[dict], list[dict]]:
    """Carry each previously published bar the fresh series omits from its interior.

    Returns ``(series, carried, refused)``. ``series`` is ``fresh`` with the carried
    bars merged in, ascending; a symbol with nothing to carry keeps its fresh list
    object unchanged. ``carried`` / ``refused`` are one record per session.

    The rules, each deliberate:

    * **Interior only.** A session is a candidate only when it lies strictly
      between the fresh series' first and last bar. The ends move for legitimate
      reasons (the lookback window rolls forward; a symbol's newest session is not
      yet printed), and extending a series is not this function's business.
    * **The fresh bar wins.** A session the fresh series carries is never
      touched, whatever the previous publish said about it.
    * **NYSE sessions only.** A dropped non-session date is not a lost bar.
    * **Onto the fresh basis.** The artifact is dividend-adjusted, so the
      previous publish can sit on an older basis. The carried close is rescaled
      by ``fresh / previous`` on the nearest fresh bar BEFORE it (always
      required: an adjustment that became known after the previous publish has an
      ex-date after it, so it rescaled that bar and the carried one alike). When
      the nearest fresh bar AFTER it is also in the previous publish, the two
      factors must agree within ``tolerance``; otherwise the carry is refused,
      because a corporate action sits between them and one factor would be wrong
      on one side. The upper anchor is optional because the day after a session
      is lost, the previous publish ends ON that session (2026-09-23 was exactly
      this case).
    """
    series: dict[str, list[tuple[str, float]]] = {}
    carried: list[dict] = []
    refused: list[dict] = []
    for sym, fresh_series in fresh.items():
        series[sym] = fresh_series
        prev_raw = previous.get(sym)
        if len(fresh_series) < 2 or not prev_raw:
            continue
        prev = _coerce_series(prev_raw)
        if prev is None:
            refused.append({"symbol": sym, "date": None, "reason": "previous_series_malformed"})
            continue
        fresh_map = {d: c for d, c in fresh_series}
        fresh_dates = sorted(fresh_map)
        first, last = fresh_dates[0], fresh_dates[-1]
        candidates = sorted(d for d in prev if first < d < last and d not in fresh_map)
        if not candidates:
            continue
        additions: list[tuple[str, float]] = []
        for day in candidates:
            if not _is_session(day):
                refused.append({"symbol": sym, "date": day, "reason": "not_a_session"})
                continue
            i = bisect_left(fresh_dates, day)
            lo, hi = fresh_dates[i - 1], fresh_dates[i]
            if not (prev.get(lo) and fresh_map[lo] and prev[day] > 0):
                refused.append({"symbol": sym, "date": day, "reason": "no_lower_anchor"})
                continue
            factor = fresh_map[lo] / prev[lo]
            if prev.get(hi):
                factor_hi = fresh_map[hi] / prev[hi]
                if abs(factor / factor_hi - 1.0) > tolerance:
                    refused.append({
                        "symbol": sym, "date": day, "reason": "basis_factor_disagreement",
                        "factor_before": factor, "factor_after": factor_hi,
                    })
                    continue
            close = round(prev[day] * factor, 6)
            additions.append((day, close))
            carried.append({
                "symbol": sym, "date": day, "close": close,
                "previous_close": prev[day], "factor": factor,
            })
        if additions:
            series[sym] = sorted([*fresh_series, *additions])
    return series, carried, refused


def _is_missing_object(exc: Exception) -> bool:
    """True when ``exc`` means "no such S3 object" and nothing else."""
    response = getattr(exc, "response", None)
    code = response.get("Error", {}).get("Code") if isinstance(response, dict) else None
    return code in {"NoSuchKey", "404"} or type(exc).__name__.lstrip("_") == "NoSuchKey"


def read_published_close_history(s3_client: Any, bucket: str) -> tuple[dict[str, Any] | None, str]:
    """The previously published consolidated ``series`` map → ``(series, basis)``.

    A thin view over :func:`read_published_consolidated`, which returns the whole
    document (the ``currency`` map and ``carried_series`` marks ride with it).
    """
    doc, basis = read_published_consolidated(s3_client, bucket)
    return (doc["series"] if doc else None), basis


def read_published_consolidated(s3_client: Any, bucket: str) -> tuple[dict[str, Any] | None, str]:
    """The previously published consolidated document → ``(doc, basis)``.

    ``basis`` is ``"read"``, ``"absent"`` or ``"unreadable"``.

    **This read is RUN STATE, not an input** (`alpha-engine-config-I10891`): the run
    publishes this same key, so what it reads here is the base of what it writes.
    Under a shadow root it must resolve to the shadow's own copy, which
    :func:`shadow.interceptor.own_state_reads` does. Read as a live input, the
    publish of the same key a moment later raises ``ShadowGuardViolation``; read
    live without being recorded, a shadow run would carry v1's bars into its own
    output and grade v1 against itself. Outside a shadow root the scope is inert.
    """
    from shadow.interceptor import own_state_reads

    try:
        with own_state_reads():
            obj = s3_client.get_object(Bucket=bucket, Key=CONSOLIDATED_CLOSE_HISTORY_KEY)
        doc = json.loads(obj["Body"].read())
        series = doc["series"]
        if not isinstance(series, dict):
            raise TypeError(f"'series' is {type(series).__name__}, not an object")
    except Exception as exc:  # noqa: BLE001 - see the three-part rationale below
        if _is_missing_object(exc):
            logger.info(
                "[metron_market_data] no previously published %s — nothing to carry forward "
                "(first publish, or a fresh shadow root)", CONSOLIDATED_CLOSE_HISTORY_KEY,
            )
            return None, "absent"
        # DELIBERATE degrade, recorded at ERROR.
        # (a) Failure mode: the previous publish exists but could not be read or
        #     parsed (throttle, permissions, truncated body, schema change).
        # (b) The primary deliverable survives: this run publishes exactly what the
        #     pre-I11556 code published — the fresh series, with no carry. Failing
        #     the run instead would withhold every fresh bar to protect a few old ones.
        # (c) Recording surface: this ERROR line, and `carry_base: "unreadable"` in the
        #     unit's result, which rides on the D21 run manifest.
        logger.error(
            "[metron_market_data] previously published %s unreadable (%s: %s) — publishing "
            "WITHOUT the interior-bar carry-forward; any session a source omitted this run is "
            "dropped from the artifact (alpha-engine-config-I11556)",
            CONSOLIDATED_CLOSE_HISTORY_KEY, type(exc).__name__, exc,
        )
        return None, "unreadable"
    return doc, "read"


def _log_carry(carried: list[dict], refused: list[dict]) -> None:
    """One aggregated line for the carried bars, one for the refused ones."""
    if carried:
        logger.warning(
            "[metron_market_data] close_history carried %d interior bar(s) across %d symbol(s) "
            "forward from the previously published %s, because this run's source omitted them "
            "(alpha-engine-config-I11556): %s",
            len(carried), len({c["symbol"] for c in carried}), CONSOLIDATED_CLOSE_HISTORY_KEY,
            ", ".join(
                f"{c['symbol']}@{c['date']}={c['close']:g}"
                + ("" if abs(c["factor"] - 1.0) < 1e-12 else f" (x{c['factor']:.6f})")
                for c in carried
            ),
        )
    if refused:
        logger.warning(
            "[metron_market_data] close_history REFUSED to carry %d interior bar(s) the source "
            "omitted — those sessions are missing from this publish (alpha-engine-config-I11556): %s",
            len(refused),
            ", ".join(f"{r['symbol']}@{r['date']}:{r['reason']}" for r in refused),
        )


# ── Absent-series carry + shrink guard (alpha-engine-config-I12688) ──────────
#
# The interior carry above keeps a bar inside a series the run DID answer. It
# keeps nothing for a series the run did not answer at all. On 2026-10-16 a D21
# run answered 80 of the ~953 series the previous publish carried, and
# ``consolidated.json`` was overwritten with those 80 (4.4 MB against ~56.9 MB).
# The header was well-formed, so Metron accepted it. 13 of the Demo household's 25
# reference symbols then kept their 10-15 bars for two days, unmarked, and moved
# its served TWR by -41 bp. The publish now cannot shrink silently, in two parts:
#
# * **Carry, marked.** A series the previous publish carried and this run omits is
#   republished as it was, and named in the artifact's ``carried_series`` map with
#   its last bar date. A consumer reading the artifact can see which series are an
#   estimate (the last published value), rather than infer it from a date.
# * **Fail loud.** When the run answered fewer than
#   ``1 - SERIES_SHRINK_FAIL_FRACTION`` of the previously published series, the unit
#   still publishes the carried artifact (the best estimate available) but returns
#   ``status: "error"``, so the phase marker, the run manifest and the EOD run all go
#   red. A shrink of that size is a source or universe fault, not churn.

#: Most NYSE sessions an absent series is carried past its last bar. A symbol that
#: legitimately leaves the universe (a sold holding, an index deletion) stops being
#: carried after this many sessions and drops from the artifact, logged. One week:
#: long enough to outlast a source outage across a weekend, short enough that a
#: carried series never passes for a live one.
ABSENT_SERIES_MAX_CARRY_SESSIONS = 5

#: Largest fraction of the previously published series a run may fail to answer
#: before the unit fails loud. Day-to-day universe churn is a handful of symbols out
#: of ~950 (well under 1%); 2026-10-16 was 92%.
SERIES_SHRINK_FAIL_FRACTION = 0.10


def carry_forward_absent_series(
    fresh: dict[str, list[tuple[str, float]]],
    previous: dict[str, Any],
    trading_day: date,
    *,
    max_sessions: int = ABSENT_SERIES_MAX_CARRY_SESSIONS,
) -> tuple[dict[str, list[tuple[str, float]]], list[dict], list[dict]]:
    """Republish each previously published series this run's source omitted entirely.

    Returns ``(series, carried, dropped)``. ``series`` is ``fresh`` plus the carried
    series (a symbol the run answered keeps its fresh list object unchanged).
    ``carried`` / ``dropped`` hold one record per symbol, sorted by symbol.

    A symbol is *absent* when it is missing from ``fresh`` or its fresh series is
    empty. It is carried, unchanged, when its previous series is well-formed, its
    last bar is on or before ``trading_day`` (a bar after the run date is never
    published, alpha-engine-config-I10893), and that bar is at most ``max_sessions``
    NYSE sessions behind ``trading_day``. Otherwise it is dropped, with the reason.
    Deterministic: the same ``fresh`` and ``previous`` give the same output.
    """
    from nousergon_lib.dates import count_trading_days

    series: dict[str, list[tuple[str, float]]] = dict(fresh)
    carried: list[dict] = []
    dropped: list[dict] = []
    for sym in sorted(previous):
        if fresh.get(sym):
            continue
        prev = _coerce_series(previous[sym]) if previous[sym] else None
        if not prev:
            dropped.append({"symbol": sym, "last_date": None, "reason": "previous_series_malformed"})
            continue
        last = max(prev)
        try:
            last_day = date.fromisoformat(last)
        except ValueError:
            dropped.append({"symbol": sym, "last_date": last, "reason": "previous_series_malformed"})
            continue
        if last_day > trading_day:
            dropped.append({"symbol": sym, "last_date": last, "reason": "bar_after_run_date"})
            continue
        stale = count_trading_days(last_day, trading_day)
        if stale > max_sessions:
            dropped.append({
                "symbol": sym, "last_date": last, "reason": "carry_expired", "sessions_stale": stale,
            })
            continue
        series[sym] = sorted(prev.items())
        carried.append({"symbol": sym, "last_date": last, "sessions_stale": stale})
    return series, carried, dropped


def series_shrink_verdict(
    fresh: dict[str, list[tuple[str, float]]],
    previous: dict[str, Any] | None,
    *,
    fail_fraction: float = SERIES_SHRINK_FAIL_FRACTION,
) -> dict:
    """How many of the previously published series this run's source answered.

    ``verdict`` is ``"ok"``, ``"shrunk"`` (more than ``fail_fraction`` of them
    unanswered) or ``"unmeasurable"`` (no previous publish to measure against: a
    first publish, a fresh shadow root, or an unreadable previous object, which
    :func:`read_published_consolidated` already records at ERROR).
    """
    if not previous:
        return {"verdict": "unmeasurable", "previous_series": 0, "answered": 0, "missing": 0}
    answered = sum(1 for sym in previous if fresh.get(sym))
    missing = len(previous) - answered
    verdict = "shrunk" if missing > fail_fraction * len(previous) else "ok"
    return {
        "verdict": verdict, "previous_series": len(previous), "answered": answered,
        "missing": missing, "fail_fraction": fail_fraction,
    }


def _log_absent_carry(carried: list[dict], dropped: list[dict], shrink: dict) -> None:
    """One line each for carried and dropped series; ERROR when the shrink guard trips."""
    if carried:
        logger.warning(
            "[metron_market_data] close_history CARRIED %d series this run's source omitted "
            "entirely, republished unchanged and marked in `carried_series` "
            "(alpha-engine-config-I12688): %s",
            len(carried), ", ".join(f"{c['symbol']}@{c['last_date']}" for c in carried),
        )
    if dropped:
        logger.warning(
            "[metron_market_data] close_history DROPPED %d series the previous publish carried "
            "and this run omitted (alpha-engine-config-I12688): %s",
            len(dropped), ", ".join(f"{d['symbol']}:{d['reason']}" for d in dropped),
        )
    if shrink["verdict"] == "shrunk":
        logger.error(
            "[metron_market_data] close_history SHRINK GUARD: this run answered %d of the %d "
            "series the previous %s carried (%d missing, limit %.0f%%). The missing series are "
            "carried, marked, and the unit fails loud (alpha-engine-config-I12688)",
            shrink["answered"], shrink["previous_series"], CONSOLIDATED_CLOSE_HISTORY_KEY,
            shrink["missing"], 100 * shrink["fail_fraction"],
        )


# ── Per-session coverage (alpha-engine-config-I7218) ──────────────────────────
#
# On 2026-07-21, 07-22 and 07-31 the consolidated artifact carried a close for only
# 746-794 of ~957 series, and every forward-return grade anchored on those days
# silently dropped 17-22% of its cross-section. The heal paths (I11553, I11556) make a
# short session unlikely, but an unfilled hole still uploads. So the artifact states
# its own per-date coverage, and a session well below its neighbours is recorded as
# incomplete, by name, rather than being indistinguishable from a whole day.

#: A session whose series count is below this fraction of the median count over the
#: sessions immediately before it is recorded as incomplete.
SESSION_COVERAGE_MIN_FRACTION = 0.95
#: How many preceding sessions form that median.
SESSION_COVERAGE_TRAILING_SESSIONS = 5
#: How many sessions, ending at the run date, are graded. Older history is reported
#: in ``coverage_by_date`` but not graded: listings and delistings over the multi-year
#: window move the count for reasons that are not holes.
SESSION_COVERAGE_GRADED_SESSIONS = 30


def session_coverage(
    series: dict[str, list[tuple[str, float]]],
    trading_day: date,
    *,
    min_fraction: float = SESSION_COVERAGE_MIN_FRACTION,
    trailing: int = SESSION_COVERAGE_TRAILING_SESSIONS,
    graded: int = SESSION_COVERAGE_GRADED_SESSIONS,
) -> tuple[dict[str, int], dict[str, dict]]:
    """Per-date series counts, and the graded sessions that fall short of their neighbours.

    Returns ``(coverage_by_date, incomplete_sessions)``. ``coverage_by_date`` maps every
    date any series carries to the number of series with a close on it, so a consumer
    can see a hole without recounting every series. ``incomplete_sessions`` maps each of
    the last ``graded`` NYSE sessions ending at ``trading_day`` whose count is below
    ``min_fraction`` of the median over its ``trailing`` preceding sessions to
    ``{tickers, trailing_median, floor}``. A session no series carries counts as 0, so
    a wholly missing day is caught too. Non-sessions (holidays, weekends) are counted
    but never graded: a foreign listing trading on a US holiday is not a hole.
    """
    from statistics import median

    from nousergon_lib.dates import is_trading_day, previous_trading_day

    counts: dict[str, int] = {}
    for points in series.values():
        for day in {str(d)[:10] for d, _c in points}:
            counts[day] = counts.get(day, 0) + 1
    coverage_by_date = dict(sorted(counts.items()))
    if not counts:
        return coverage_by_date, {}

    anchor = trading_day if is_trading_day(trading_day) else previous_trading_day(trading_day)
    sessions = [anchor]
    while len(sessions) < graded + trailing:
        sessions.append(previous_trading_day(sessions[-1]))
    sessions = [d.isoformat() for d in reversed(sessions)]  # oldest first
    first_bar = min(counts)

    incomplete: dict[str, dict] = {}
    for i in range(trailing, len(sessions)):
        window = sessions[i - trailing:i]
        if window[0] < first_bar:
            continue  # the artifact does not reach back far enough to form the median
        day = sessions[i]
        trailing_median = median(counts.get(d, 0) for d in window)
        floor = min_fraction * trailing_median
        have = counts.get(day, 0)
        if have < floor:
            incomplete[day] = {
                "tickers": have, "trailing_median": trailing_median, "floor": round(floor, 2),
            }
    return coverage_by_date, incomplete


def _log_incomplete_sessions(incomplete: dict[str, dict]) -> None:
    """One ERROR line naming every incomplete session (alpha-engine-config-I7218)."""
    if incomplete:
        logger.error(
            "[metron_market_data] close_history INCOMPLETE SESSIONS: %d session(s) carry fewer "
            "than %.0f%% of the series their trailing %d-session median carries; recorded in "
            "`incomplete_sessions` (alpha-engine-config-I7218): %s",
            len(incomplete), 100 * SESSION_COVERAGE_MIN_FRACTION,
            SESSION_COVERAGE_TRAILING_SESSIONS,
            ", ".join(
                f"{d}={v['tickers']}/{v['trailing_median']:g}" for d, v in sorted(incomplete.items())
            ),
        )


def collect_history(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None,
    period: str = DEFAULT_HISTORY_PERIOD,
    close_history_source: CloseHistorySource | None = None,
    fx_history_source: FxHistorySource | None = None,
) -> dict:
    """Write per-symbol close-history + per-currency FX-history artifacts for Metron's
    held universe (Performance NAV reconstruction + as-of-date realized/dividend FX):

        market_data/close_history/{yf_symbol}.json  {schema_version, yf_symbol, currency,
            adjustment_basis, closes: [[date, close], …]}
        market_data/fx_history/{CCY}.json           {schema_version, currency, base, rates: [[date, rate], …]}

    close_history basis (config#1865): sourced primarily from ``reference/price_cache/``
    (dividend-adjusted — ``auto_adjust=True``), gap-filled via yfinance for symbols
    price_cache doesn't cover, OR whose cached bar has gone stale beyond
    ``PRICE_CACHE_MAX_STALE_TRADING_DAYS`` trading days (config#1865-followup — price_cache
    only refreshes weekly, so "covered" alone is not "current"; a stale symbol is routed to
    the same gap-fill path as a genuinely uncovered one rather than silently publishing a
    week-old close). Both use the same dividend-adjusted basis, so the series is never a
    split-only/dividend-adjusted chimera. This dedups the independent yfinance fetch
    ``collect_history`` used to make for every symbol against the SP1500-overlap universe
    ``collectors/prices.py`` already refreshes weekly. Pre-#1865 this was an independent
    yfinance fetch at ``auto_adjust=False`` (split-only) — see
    ``_price_cache_close_history``'s docstring for the full basis-change and
    staleness-fallback rationale (Operator decision 2026-07-08 + Brian ruling 2026-07-15).

    Point-in-time bound (alpha-engine-config-I10893): every series is bounded to
    ``[run_date − period, run_date]`` — the price_cache read, the yfinance gap-fill and
    the FX fetch all derive their window from ``run_date`` (default: last closed
    session via ``dates.default_run_date``), and every series is checked by
    ``dates.assert_no_bar_after`` before anything is written. A bar after run_date
    RAISES; it is never trimmed at the write site.

    Interior-bar carry-forward (alpha-engine-config-I11556): every series is rebuilt
    from its sources, so a session a source stops answering would vanish from the
    artifact. A session the previously published consolidated artifact carried strictly
    inside a series, and this run's source omitted, is carried forward onto the fresh
    basis (:func:`carry_forward_interior_bars`); a fresh bar always wins. That read is
    run state under a shadow root (:func:`read_published_close_history`).

    No silent shrink (alpha-engine-config-I12688): a series the previous publish carried
    and this run's source omitted entirely is republished unchanged and named, with its
    last bar date, in the consolidated artifact's ``carried_series`` map, for at most
    ``ABSENT_SERIES_MAX_CARRY_SESSIONS`` sessions (:func:`carry_forward_absent_series`).
    When the source answered fewer than ``1 - SERIES_SHRINK_FAIL_FRACTION`` of the
    previously published series, the carried artifact is still published but the unit
    returns ``status: "error"`` (:func:`series_shrink_verdict`).

    Per-session coverage (alpha-engine-config-I7218): the consolidated artifact carries
    ``coverage_by_date`` (series count per date) and ``incomplete_sessions`` (each of the
    last ``SESSION_COVERAGE_GRADED_SESSIONS`` sessions below
    ``SESSION_COVERAGE_MIN_FRACTION`` of its trailing median), logged at ERROR. An
    incomplete session is recorded, not refused: the artifact is still the best estimate
    to publish, and the unit's status is unchanged (:func:`session_coverage`).

    Idempotent (full-series overwrite each run). Injectable sources/S3 for tests."""
    from datetime import date as _date

    from dates import assert_no_bar_after, default_run_date

    if run_date is None:
        run_date = default_run_date()
    trading_day = _date.fromisoformat(str(run_date)[:10])
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    holdings, currencies = load_price_derived_universe(bucket, s3_client)
    if not holdings:
        return {"status": "skipped", "reason": "empty price-derived universe", "universe": 0}
    ccy_by_yf = {h["yf_symbol"]: h["currency"] for h in holdings}
    # Held symbols + the factor/sector ETFs Metron's risk/attribution need (metron-ops#43),
    # + the major-index ETF proxies (so the Overview markets strip resolves YTD/LTM for
    # QQQ/IWM/ONEQ — not just SPY, which only worked because it's in RISK_FACTOR_ETFS),
    # + the fund-proxy ETFs (close_history backstop for the late-fund-NAV reconcile),
    # + the Demo household's funds (its DEMO- twins are chained off these closes). All
    # USD, independent of holdings — without them the spine has no close_history for these.
    hist_symbols = sorted(
        set(ccy_by_yf) | set(RISK_FACTOR_ETFS) | set(INDEX_PROXY_SYMBOLS) | set(FUND_PROXY_ETFS)
        | set(DEMO_HOUSEHOLD_FUND_ETFS)
    )
    closes = (
        close_history_source
        or _price_cache_close_history(s3_client, bucket, period, reference_day=trading_day)
    )(hist_symbols)
    fx = (
        fx_history_source
        or (lambda ccys: _yfinance_fx_history(ccys, period, trading_day=trading_day))
    )(currencies)
    # alpha-engine-config-I11556: a session the previous publish carried inside a
    # series, and this run's source omitted, is carried forward rather than dropped.
    previous_doc, carry_base = read_published_consolidated(s3_client, bucket)
    previous = previous_doc["series"] if previous_doc else None
    carried: list[dict] = []
    refused: list[dict] = []
    absent_carried: list[dict] = []
    absent_dropped: list[dict] = []
    # alpha-engine-config-I12688: measured on what the SOURCE answered, before any carry.
    shrink = series_shrink_verdict(closes, previous)
    if previous:
        closes, carried, refused = carry_forward_interior_bars(closes, previous)
        _log_carry(carried, refused)
        closes, absent_carried, absent_dropped = carry_forward_absent_series(closes, previous, trading_day)
    _log_absent_carry(absent_carried, absent_dropped, shrink)
    previous_ccy = (previous_doc or {}).get("currency") or {}
    carried_ccy = {
        c["symbol"]: previous_ccy.get(c["symbol"]) or ccy_by_yf.get(c["symbol"], "USD")
        for c in absent_carried
    }
    carried_marks = {c["symbol"]: c["last_date"] for c in absent_carried}
    # alpha-engine-config-I7218: measured on what will be published, after every carry.
    coverage_by_date, incomplete_sessions = session_coverage(closes, trading_day)
    _log_incomplete_sessions(incomplete_sessions)
    carry_result = {
        "incomplete_sessions": sorted(incomplete_sessions),
        "carry_base": carry_base, "carried_bars": len(carried), "carry_refused": len(refused),
        "carried_series": len(absent_carried), "dropped_series": len(absent_dropped),
        "series_shrink": shrink,
        "stale_series": _log_stale_bars(
            "close_history", {s: series[-1][0] for s, series in closes.items() if series}, trading_day,
        ),
    }
    # A shrink this size is a source or universe fault: the carried artifact is still
    # the best estimate to publish, but the unit must not report success.
    shrink_error = (
        f"close_history shrink guard: source answered {shrink['answered']} of "
        f"{shrink['previous_series']} previously published series (alpha-engine-config-I12688)"
        if shrink["verdict"] == "shrunk" else None
    )
    for yf_sym, series in closes.items():
        assert_no_bar_after([d for d, _c in series], trading_day,
                            artifact=f"{CLOSE_HISTORY_PREFIX}{yf_sym}.json")
    for ccy, series in fx.items():
        assert_no_bar_after([d for d, _r in series], trading_day,
                            artifact=f"{FX_HISTORY_PREFIX}{ccy}.json")
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN history: %d close series, %d fx series", len(closes), len(fx))
        return {
            "status": "error" if shrink_error else "ok_dry_run",
            **({"error": shrink_error} if shrink_error else {}),
            "close_series": len(closes), "fx_series": len(fx), **carry_result,
        }
    try:
        for yf_sym, series in sorted(closes.items()):
            if yf_sym in carried_marks:
                continue  # unchanged since the previous publish; its per-symbol file already says so
            _write_json(s3_client, bucket, f"{CLOSE_HISTORY_PREFIX}{yf_sym}.json", {
                "schema_version": CLOSE_HISTORY_SCHEMA_VERSION, "yf_symbol": yf_sym,
                "currency": ccy_by_yf.get(yf_sym, "USD"),
                "adjustment_basis": CLOSE_HISTORY_ADJUSTMENT_BASIS,
                "closes": [list(p) for p in series]})
        for ccy, series in sorted(fx.items()):
            _write_json(s3_client, bucket, f"{FX_HISTORY_PREFIX}{ccy}.json", {
                "schema_version": FX_HISTORY_SCHEMA_VERSION, "currency": ccy,
                "base": BASE_CURRENCY, "rates": [list(p) for p in series]})
        # Consolidated artifact (metron-ops#233): a single file with all symbols' close
        # series + currency map, so the consumer reads one S3 get_object instead of N.
        # Written alongside per-ticker files during the transition period.
        _write_json(s3_client, bucket, CONSOLIDATED_CLOSE_HISTORY_KEY, {
            "schema_version": CLOSE_HISTORY_SCHEMA_VERSION,
            "adjustment_basis": CLOSE_HISTORY_ADJUSTMENT_BASIS,
            "series": {sym: [list(p) for p in series] for sym, series in closes.items()},
            "currency": {sym: carried_ccy.get(sym) or ccy_by_yf.get(sym, "USD") for sym in closes},
            # alpha-engine-config-I12688: every series republished unchanged because this
            # run's source omitted it, with its last bar date. Always present ({} when none),
            # so a reader never has to tell "none carried" from "not reported".
            "carried_series": carried_marks,
            # alpha-engine-config-I7218: series count per date, and each graded session
            # short of its trailing median. Both always present ({} when none).
            "coverage_by_date": coverage_by_date,
            "incomplete_sessions": incomplete_sessions,
        })
    except Exception as e:  # fail loud to the phase registry
        logger.error("[metron_market_data] history write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote %d close-history + %d fx-history series", len(closes), len(fx))
    # `fx_currencies`: alpha-engine-config-I10855 — the run-manifest recording
    # site needs the actual currency codes written this run (fx_history/{ccy}.json
    # has no consolidated companion file the way close_history does), never a
    # guessed/static list.
    if shrink_error:
        return {
            "status": "error", "error": shrink_error, "close_series": len(closes),
            "fx_series": len(fx), "fx_currencies": sorted(fx.keys()), **carry_result,
        }
    return {
        "status": "ok", "close_series": len(closes), "fx_series": len(fx),
        "fx_currencies": sorted(fx.keys()), **carry_result,
    }


def collect_reference(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None, sector_source: SectorSource | None = None,
    country_source: CountrySource | None = None,
    benchmark_source: BenchmarkWeightsSource | None = None, earnings_source: EarningsSource | None = None,
) -> dict:
    """Write the GICS-sectors + earnings reference artifacts for Metron's held universe —
    moving Metron's last external (yfinance) fetches to the spine:

        market_data/sectors/latest.json   {schema_version, as_of, sectors: {yf_symbol: gics}, countries: {yf_symbol: country}, spy_sector_weights: {sector: weight}}
        market_data/earnings/latest.json   {schema_version, as_of, earnings: {yf_symbol: date_iso}}

    Keyed by yf_symbol (consistent with the closes artifact). Injectable sources/S3.
    Sector + country share a single ``.info`` pass when neither is injected."""
    if run_date is None:
        from dates import default_run_date  # config#1014: trading-day axis

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    holdings, _ = load_metron_universe(bucket, s3_client)
    if not holdings:
        return {"status": "skipped", "reason": "empty metron universe", "universe": 0}
    yf_symbols = sorted({h["yf_symbol"] for h in holdings})
    # Sector + country come from one ``.info`` pass; an injected source overrides its
    # dimension (tests), and the shared fetch only runs if a real fetch is still needed.
    fetched_sectors: dict[str, str] | None = None
    fetched_countries: dict[str, str] | None = None
    if sector_source is None or country_source is None:
        fetched_sectors, fetched_countries = _yfinance_classification(yf_symbols)
    sectors = sector_source(yf_symbols) if sector_source else (fetched_sectors or {})
    countries = country_source(yf_symbols) if country_source else (fetched_countries or {})
    spy_weights = (benchmark_source or _yfinance_spy_weights)()
    earnings = (earnings_source or _yfinance_earnings)(yf_symbols, _run_date_anchor(run_date))
    sectors_artifact = {"schema_version": SECTORS_SCHEMA_VERSION, "as_of": run_date,
                        "sectors": dict(sorted(sectors.items())),
                        "countries": dict(sorted(countries.items())),
                        "spy_sector_weights": dict(sorted(spy_weights.items()))}
    earnings_artifact = {"schema_version": EARNINGS_SCHEMA_VERSION, "as_of": run_date,
                         "earnings": dict(sorted(earnings.items()))}
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN reference: %d sectors, %d countries, %d spy-weights, %d earnings",
                    len(sectors), len(countries), len(spy_weights), len(earnings))
        return {"status": "ok_dry_run", "sectors": len(sectors), "countries": len(countries), "earnings": len(earnings)}
    try:
        _write_json(s3_client, bucket, f"{SECTORS_PREFIX}latest.json", sectors_artifact)
        _write_json(s3_client, bucket, f"{EARNINGS_PREFIX}latest.json", earnings_artifact)
    except Exception as e:  # fail loud
        logger.error("[metron_market_data] reference write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote %d sectors + %d countries + %d spy-weights + %d earnings",
                len(sectors), len(countries), len(spy_weights), len(earnings))
    return {"status": "ok", "sectors": len(sectors), "countries": len(countries),
            "spy_weights": len(spy_weights), "earnings": len(earnings)}


#: How many of each series' most recent observations get their FIRST-release
#: date recorded (`alpha-engine-config-I11203`). A parity difference of the
#: form "the shadow has one more observation" is at most a day or two of
#: publication lag; five covers a long weekend with room.
FRED_FIRST_RELEASE_TAIL = 5


def _fred_publication_evidence(
    series: dict[str, list[tuple[str, float]]], api_key: str
) -> dict[str, dict]:
    """The vendor's own publication facts for each series this run read.

    `alpha-engine-config-I11203` (Brian's "proven v1 cause" ruling). Per series:

    * ``last_updated`` — FRED's ``last_updated`` for the series, read AFTER the
      observations, so it is an UPPER bound on when the version this run read
      was published;
    * ``first_released`` — for the last :data:`FRED_FIRST_RELEASE_TAIL`
      observations, the date each value was FIRST released
      (``output_type=4``, "initial release only").

    Together they let `shadow.parity` PROVE that an observation one side has
    and the other lacks was first released on a later day than the other
    side's version was last updated — which is what a v1-side timing cause
    is — rather than assert it. Fail-soft per series and per fact: a missing
    fact is missing evidence, which leaves the difference strict.
    """
    import urllib.parse
    import urllib.request

    def _get(endpoint: str, params: dict) -> dict:
        query = urllib.parse.urlencode({**params, "api_key": api_key, "file_type": "json"})
        with urllib.request.urlopen(f"https://api.stlouisfed.org/fred/{endpoint}?{query}", timeout=15) as resp:
            return _fred_json(resp, api_key)

    out: dict[str, dict] = {}
    for sid, observations in series.items():
        facts: dict = {}
        tail = [obs_date for obs_date, _ in observations[-FRED_FIRST_RELEASE_TAIL:]]
        try:
            payload = _get("series/observations", {
                "series_id": sid, "observation_start": tail[0], "output_type": 4,
                "realtime_start": "1776-07-04", "realtime_end": "9999-12-31",
            })
            facts["first_released"] = {
                str(row["date"]): str(row["realtime_start"])
                for row in payload.get("observations", [])
                if row.get("date") in tail and row.get("realtime_start")
            }
        except Exception as e:  # noqa: BLE001 - evidence only; its absence keeps parity strict
            logger.warning("[metron_market_data] FRED first-release dates unavailable for %s: %s", sid, e)
        try:
            raw = str((_get("series", {"series_id": sid}).get("seriess") or [{}])[0].get("last_updated") or "")
            moment = datetime.fromisoformat(raw)
            if moment.tzinfo is None:
                # FRED always carries an offset; a naive stamp is not a publish
                # TIME anyone can compare, so it is not recorded, not guessed.
                raise ValueError(f"no UTC offset in {raw!r}")
            facts["last_updated"] = (moment.timestamp(), raw)
        except Exception as e:  # noqa: BLE001 - evidence only; its absence keeps parity strict
            logger.warning("[metron_market_data] FRED last_updated unavailable for %s: %s", sid, e)
        if facts:
            out[sid] = facts
    return out


def _vendor_publication_guards(key: str, evidence: dict[str, dict]) -> list[dict]:
    """Manifest guard entries carrying :func:`_fred_publication_evidence`.

    Machine-readable by construction: the fact is in ``value`` (POSIX seconds,
    UTC) and the addressed series or observation is in ``key`` —
    ``<key>#$.series.<sid>`` for the series' ``last_updated`` and
    ``<key>#$.series.<sid>@<observation date>`` for one observation's first
    release (its date at 00:00 UTC). `detail` repeats both for a human.
    """
    from dates import VENDOR_FIRST_RELEASED_GUARD, VENDOR_PUBLISHED_AT_GUARD

    guards: list[dict] = []
    for sid, facts in sorted(evidence.items()):
        if "last_updated" in facts:
            seconds, raw = facts["last_updated"]
            guards.append({
                "guard": VENDOR_PUBLISHED_AT_GUARD, "mode": "observe", "verdict": "recorded",
                "detail": (
                    f"FRED series {sid} last_updated {raw}, read after this run's observations: an "
                    "upper bound on when the version it read was published (alpha-engine-config-I11203)"
                ),
                "key": f"{key}#$.series.{sid}", "value": seconds, "baseline": None,
            })
        for obs_date, released in sorted((facts.get("first_released") or {}).items()):
            try:
                day = date.fromisoformat(released)
            except ValueError:
                continue
            guards.append({
                "guard": VENDOR_FIRST_RELEASED_GUARD, "mode": "observe", "verdict": "recorded",
                "detail": f"FRED series {sid} observation {obs_date} first released {released}",
                "key": f"{key}#$.series.{sid}@{obs_date}",
                "value": datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp(),
                "baseline": None,
            })
    return guards


def collect_macro(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None, api_key: str | None = None, macro_source: MacroSource | None = None,
    release_source: Callable[[list[str], str], tuple[dict, list]] | None = None,
    publication_source: Callable[[dict[str, list[tuple[str, float]]]], dict[str, dict]] | None = None,
) -> dict:
    """Write the macro-indicator artifact for Metron's Macro page — Metron's LAST direct
    external fetch (FRED) moved to the spine:

        market_data/macro/latest.json
            {schema_version, as_of, series: {series_id: [[date, value], …]},
             next_release: {series_id: "YYYY-MM-DD"},
             release_events: [{date, kind, series_id, label}, …]}

    Fetches the 7 FRED series Metron renders as ~2y observation history, plus (v2) each
    series' next scheduled release date and the forward macro event calendar (FOMC +
    curated CPI/employment/claims releases) for the Macro "Next expected" column + the
    Calendar page (metron-ops#49/#13). Injectable source(s)/S3 for tests; FRED key from
    ``nousergon_lib.secrets`` when not injected."""
    if run_date is None:
        from dates import default_run_date  # config#1014: trading-day axis

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    if macro_source is None:
        if api_key is None:
            from nousergon_lib.secrets import get_secret
            api_key = get_secret("FRED_API_KEY", required=False, default="")
        series = _fred_series_history(METRON_MACRO_SERIES, _run_date_anchor(run_date), api_key)
    else:
        series = macro_source(METRON_MACRO_SERIES, _run_date_anchor(run_date))
    if not series:
        return {"status": "skipped", "reason": "no macro series (FRED key unset or fetch failed)"}
    # alpha-engine-config-I11203: the vendor's own publication facts for each
    # series this run read, recorded on the manifest as parity evidence (see
    # `_fred_publication_evidence` for why each is read when it is).
    if publication_source is not None:
        publication = publication_source(series)
    elif macro_source is None and api_key:
        publication = _fred_publication_evidence(series, api_key)
    else:
        publication = {}
    # v2: next-release dates + the macro event calendar. Best-effort — a FRED hiccup leaves
    # them empty (the consumer degrades to "next-release not wired") and never costs the
    # series artifact, which is the primary deliverable.
    next_release: dict[str, str] = {}
    release_events: list[dict] = []
    if release_source is not None:
        next_release, release_events = release_source(METRON_MACRO_SERIES, run_date)
    elif api_key:
        try:
            next_release, release_events = _fred_macro_releases(METRON_MACRO_SERIES, api_key, run_date)
        except Exception as e:  # noqa: BLE001 - secondary calendar data; never fail the series artifact
            logger.warning("[metron_market_data] macro release info failed (non-fatal): %s", e)
    artifact = {"schema_version": MACRO_SCHEMA_VERSION, "as_of": run_date,
                "series": {sid: [list(p) for p in obs] for sid, obs in sorted(series.items())},
                "next_release": dict(sorted(next_release.items())),
                "release_events": release_events}
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN macro: %d series (not written)", len(series))
        return {"status": "ok_dry_run", "series": len(series)}
    try:
        _write_json(s3_client, bucket, f"{MACRO_PREFIX}latest.json", artifact)
    except Exception as e:  # fail loud
        logger.error("[metron_market_data] macro write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote %d macro series, %d next-release, %d events",
                len(series), len(next_release), len(release_events))
    return {"status": "ok", "series": len(series),
            "next_release": len(next_release), "release_events": len(release_events),
            "guards": _vendor_publication_guards(f"{MACRO_PREFIX}latest.json", publication)}


def _fred_macro_releases(series_ids: list[str], api_key: str, run_date: str) -> tuple[dict, list]:
    """``(next_release, release_events)`` for the Macro page — the next scheduled release
    date per series (the "Next expected" column) + the forward macro event calendar (FOMC +
    curated CPI/employment/claims releases for the Calendar page). Reuses the FRED
    release-schedule helpers in ``collectors.macro``. Per-series failures are omitted (the
    helpers already fail-soft); the whole call is best-effort at the caller."""
    from datetime import date as _date

    from collectors.macro import _fred_release_dates, _fred_release_id, build_release_calendar

    next_release: dict[str, str] = {}
    for sid in series_ids:
        rel = _fred_release_id(sid, api_key)
        if rel is None:
            continue
        future = sorted(d for d in _fred_release_dates(rel[0], api_key) if d >= run_date)
        if future:
            next_release[sid] = future[0]  # earliest scheduled date on/after run_date

    try:
        today = _date.fromisoformat(run_date)
    except ValueError:
        today = datetime.now(timezone.utc).date()
    df = build_release_calendar(api_key, today)
    events = (
        []
        if df.empty
        else [
            {"date": r["date"], "kind": r["kind"], "series_id": r["series_id"], "label": r["label"]}
            for r in df.to_dict("records")
        ]
    )
    return next_release, events


def collect_fundamentals(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None, fundamentals_source: FundamentalsSource | None = None,
) -> dict:
    """Write the tearsheet-fundamentals artifact for Metron's held universe
    (config#1022 — multiples + balance-sheet ratios, consumed by metron-ops#22):

        market_data/fundamentals/latest.json
            {schema_version, as_of, source: "yfinance", fundamentals: {yf_symbol: {info_key: value}}}

    Field values are yfinance ``Ticker.info`` pass-throughs over
    ``FUNDAMENTALS_INFO_KEYS`` — the consumer owns display/unit semantics and pins
    ``schema_version``. Daily cadence (fundamentals move quarterly; daily is plenty).
    Injectable source/S3 for tests."""
    if run_date is None:
        from dates import default_run_date  # config#1014: trading-day axis

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    holdings, _ = load_metron_universe(bucket, s3_client)
    if not holdings:
        return {"status": "skipped", "reason": "empty metron universe", "universe": 0}
    yf_symbols = sorted({h["yf_symbol"] for h in holdings})
    fundamentals = (fundamentals_source or _yfinance_fundamentals)(yf_symbols)
    artifact = {
        "schema_version": FUNDAMENTALS_SCHEMA_VERSION, "as_of": run_date,
        "source": "yfinance", "fundamentals": dict(sorted(fundamentals.items())),
    }
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN fundamentals: %d symbols (not written)", len(fundamentals))
        return {"status": "ok_dry_run", "fundamentals": len(fundamentals)}
    try:
        _write_json(s3_client, bucket, f"{FUNDAMENTALS_PREFIX}latest.json", artifact)
    except Exception as e:  # fail loud to the phase registry
        logger.error("[metron_market_data] fundamentals write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote fundamentals for %d/%d symbols", len(fundamentals), len(yf_symbols))
    return {"status": "ok", "universe": len(holdings), "fundamentals": len(fundamentals)}


def collect_analyst(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None, analyst_source: AnalystSource | None = None,
) -> dict:
    """Write the consensus-research artifact for Metron's held universe
    (metron-ops#105 — Holdings Sentiment/Consensus band + attractiveness score):

        market_data/analyst/latest.json
            {schema_version, as_of, source: "yfinance+finnhub", analyst:
                {yf_symbol: {consensus_rating, rating_score, mean_target,
                             median_target, num_analysts}}}

    FREE sources only (see ``_yfinance_analyst``). The consumer derives
    price-target upside vs the live price and owns display semantics; forward
    consensus EPS/revenue ESTIMATES are a paid feed scaffolded N/A downstream.
    Daily cadence (ratings/targets move slowly; daily is plenty). Injectable
    source/S3 for tests. Mirrors ``collect_fundamentals``."""
    if run_date is None:
        from dates import default_run_date  # config#1014: trading-day axis

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    holdings, _ = load_metron_universe(bucket, s3_client)
    if not holdings:
        return {"status": "skipped", "reason": "empty metron universe", "universe": 0}
    yf_symbols = sorted({h["yf_symbol"] for h in holdings})
    analyst = (analyst_source or _yfinance_analyst)(yf_symbols)
    artifact = {
        "schema_version": ANALYST_SCHEMA_VERSION, "as_of": run_date,
        "source": "yfinance+finnhub", "analyst": dict(sorted(analyst.items())),
    }
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN analyst: %d symbols (not written)", len(analyst))
        return {"status": "ok_dry_run", "analyst": len(analyst)}
    try:
        _write_json(s3_client, bucket, f"{ANALYST_PREFIX}latest.json", artifact)
    except Exception as e:  # fail loud to the phase registry
        logger.error("[metron_market_data] analyst write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote analyst for %d/%d symbols", len(analyst), len(yf_symbols))
    return {"status": "ok", "universe": len(holdings), "analyst": len(analyst)}


def _news_sentiment(yf_symbols: list[str]) -> dict[str, dict]:
    """Held-universe latest news-sentiment slice projected from the upstream
    ``data/news_aggregates_daily/`` parquet → ``{yf_symbol: {sentiment,
    sentiment_mean, n_articles, event_count, event_severity_max, as_of}}``.

    ``sentiment`` is the source-trust-weighted LM composite
    (``lm_sentiment_trusted_mean`` ∈ [-1, +1]) — the headline metric; the raw
    ``lm_sentiment_mean`` is kept for audit. The news universe keys by plain
    ticker, so matching is on ``yf_symbol`` (US names line up; foreign/fund
    symbols with no coverage are omitted — a gap, not a zero). If the parquet
    spans multiple dates, the most recent row per ticker wins; ``as_of`` carries
    that row's date so the consumer can show sentiment staleness honestly."""
    from collectors.daily_news import read_daily_news

    try:
        df = read_daily_news()
    except Exception as e:  # fail-soft: degrade to "sentiment unavailable"
        logger.warning("[metron_market_data] news-aggregates read failed: %s", e)
        return {}
    if df is None or getattr(df, "empty", True):
        return {}

    want = set(yf_symbols)
    out: dict[str, dict] = {}
    sub = df[df["ticker"].isin(want)]
    for sym, rows in sub.groupby("ticker"):
        row = rows.sort_values("aggregate_date").iloc[-1]  # most recent date wins
        def _num(col: str) -> float | None:
            v = row.get(col)
            try:
                f = float(v)
                return round(f, 4) if f == f else None  # NaN → None
            except (TypeError, ValueError):
                return None
        fields = {
            "sentiment": _num("lm_sentiment_trusted_mean"),
            "sentiment_mean": _num("lm_sentiment_mean"),
            "n_articles": int(row["n_articles"]) if row.get("n_articles") is not None else None,
            "event_count": int(row["event_count"]) if row.get("event_count") is not None else None,
            "event_severity_max": _num("event_severity_max"),
            "as_of": str(row["aggregate_date"])[:10] if row.get("aggregate_date") is not None else None,
        }
        if any(v is not None for v in (fields["sentiment"], fields["n_articles"])):
            out[str(sym)] = {k: v for k, v in fields.items() if v is not None}
    logger.info("[metron_market_data] sentiment: %d/%d symbols covered", len(out), len(yf_symbols))
    return out


def collect_sentiment(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None, sentiment_source: SentimentSource | None = None,
) -> dict:
    """Write the news-sentiment artifact for Metron's held universe
    (metron-ops#105 — Holdings Sentiment/Consensus band + attractiveness score):

        market_data/sentiment/latest.json
            {schema_version, as_of, source: "news_aggregates_daily(LM)", sentiment:
                {yf_symbol: {sentiment, sentiment_mean, n_articles, event_count,
                             event_severity_max, as_of}}}

    A JSON projection of the held-universe latest slice of the upstream
    `data/news_aggregates_daily/` parquet (see ``_news_sentiment``) — keeps
    Metron's spine readers uniform (no pyarrow in the API). Injectable source/S3
    for tests. Mirrors ``collect_analyst``."""
    if run_date is None:
        from dates import default_run_date  # config#1014: trading-day axis

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    holdings, _ = load_metron_universe(bucket, s3_client)
    if not holdings:
        return {"status": "skipped", "reason": "empty metron universe", "universe": 0}
    yf_symbols = sorted({h["yf_symbol"] for h in holdings})
    sentiment = (sentiment_source or _news_sentiment)(yf_symbols)
    artifact = {
        "schema_version": SENTIMENT_SCHEMA_VERSION, "as_of": run_date,
        "source": "news_aggregates_daily(LM)", "sentiment": dict(sorted(sentiment.items())),
    }
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN sentiment: %d symbols (not written)", len(sentiment))
        return {"status": "ok_dry_run", "sentiment": len(sentiment)}
    try:
        _write_json(s3_client, bucket, f"{SENTIMENT_PREFIX}latest.json", artifact)
    except Exception as e:  # fail loud to the phase registry
        logger.error("[metron_market_data] sentiment write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote sentiment for %d/%d symbols", len(sentiment), len(yf_symbols))
    return {"status": "ok", "universe": len(holdings), "sentiment": len(sentiment)}


# ── Technicals (derived from close_history — no new fetch) ────────────────────

# Minimum close observations needed before any indicator is emitted for a symbol. The
# 200-day MA is the deepest window; below it we emit only the indicators a shorter series
# supports (never a fabricated MA on too little data).
_TECH_MIN_OBS = 30
_SESSIONS_PER_YEAR = 252


def _compute_technicals(closes: list[list]) -> dict | None:
    """Indicators from an ascending ``[[date_iso, close], …]`` series → flat dict, or
    ``None`` if the series is too short / unusable. Reuses the fleet-canonical Wilder RSI +
    MACD from ``features.feature_engineer`` so the dashboard and the predictor agree on the
    definitions (per the SOTA mirror-don't-reinvent rule). Each field is independently
    gated on having enough history — a 120-day series gets RSI/50d-MA but null 200d-MA."""
    import pandas as pd

    from features.feature_engineer import _compute_macd, _compute_rsi, compute_technical_rating

    vals = [c for c in closes if isinstance(c, (list, tuple)) and len(c) == 2 and c[1] is not None]
    if len(vals) < _TECH_MIN_OBS:
        return None
    s = pd.Series([float(v[1]) for v in vals], dtype="float64")
    s = s[s > 0]
    if len(s) < _TECH_MIN_OBS:
        return None
    last = float(s.iloc[-1])

    def _round(x: float | None, n: int = 4) -> float | None:
        if x is None:
            return None
        try:
            x = float(x)
        except (TypeError, ValueError):
            return None
        return round(x, n) if x == x and x not in (float("inf"), float("-inf")) else None

    rsi = _compute_rsi(s)
    macd_line, signal_line = _compute_macd(s)
    rsi_14 = _round(rsi.iloc[-1], 2) if len(rsi) else None
    macd_hist = (
        _round(float(macd_line.iloc[-1]) - float(signal_line.iloc[-1]))
        if len(macd_line) and len(signal_line) else None
    )
    ma_50 = float(s.iloc[-50:].mean()) if len(s) >= 50 else None
    ma_200 = float(s.iloc[-200:].mean()) if len(s) >= 200 else None
    window_52w = s.iloc[-_SESSIONS_PER_YEAR:]
    high_52w = float(window_52w.max())
    low_52w = float(window_52w.min())
    rng = high_52w - low_52w
    out = {
        "rsi_14": rsi_14,
        "macd_hist": macd_hist,
        "ma_50": _round(ma_50, 4),
        "ma_200": _round(ma_200, 4),
        "pct_to_ma_50": _round(last / ma_50 - 1.0) if ma_50 else None,
        "pct_to_ma_200": _round(last / ma_200 - 1.0) if ma_200 else None,
        "high_52w": _round(high_52w, 4),
        "low_52w": _round(low_52w, 4),
        "pct_in_52w_range": _round((last - low_52w) / rng) if rng > 0 else None,
        "pct_from_52wk_high": _round(last / high_52w - 1.0) if high_52w > 0 else None,
        "mom_20d": _round(last / float(s.iloc[-21]) - 1.0) if len(s) >= 21 else None,
        "mom_60d": _round(last / float(s.iloc[-61]) - 1.0) if len(s) >= 61 else None,
    }
    # All-null → no usable indicator; treat as a coverage gap (no fabricated row).
    if not any(v is not None for v in out.values()):
        return None
    # metron-ops#293: the close-only Strong Sell..Strong Buy summary rating, computed on
    # the SAME series (no re-read). Omitted (never a fabricated `None`-filled dict) when
    # the series can't produce a single vote.
    rating = compute_technical_rating(s)
    if rating is not None:
        out["rating"] = rating
    return out


def collect_technicals(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None,
) -> dict:
    """Write per-held-symbol technical indicators for Metron's Holdings table, computed
    from the ``close_history`` artifacts this module already publishes (read back from S3 —
    **no new market-data fetch**):

        market_data/technicals/latest.json
            {schema_version, as_of, technicals: {yf_symbol: {rsi_14, macd_hist, ma_50,
             ma_200, pct_to_ma_50, pct_to_ma_200, high_52w, low_52w, pct_in_52w_range,
             mom_20d, mom_60d, rating: {score, label, ma_score, osc_score, n_buy,
             n_neutral, n_sell, n_votes}}}}

    ``rating`` (v3, additive, metron-ops#293) is the close-only TradingView-
    Technical-Ratings summary from ``features.feature_engineer.compute_technical_rating``
    — omitted per-symbol (never fabricated) when no vote is computable.

    Daily cadence (close_history refreshes daily). Universe = SP1500 ∪ Metron held/watchlist.
    Fail-soft per symbol; a symbol with no close_history / too short a series is omitted."""
    if run_date is None:
        from dates import default_run_date

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    _UNIVERSE_SOURCES.clear()
    _LAST_SP1500_SYMBOLS.clear()
    holdings, _ = load_price_derived_universe(bucket, s3_client)
    sources = {k: dict(v) for k, v in sorted(_UNIVERSE_SOURCES.items())}
    constituents_set = set(_LAST_SP1500_SYMBOLS)
    if not holdings:
        return {"status": "skipped", "reason": "empty price-derived universe", "universe": 0,
                "universe_sources": sources}
    yf_symbols = sorted({h["yf_symbol"] for h in holdings})
    technicals: dict[str, dict] = {}
    excluded: dict[str, str] = {}
    bar_dates: dict[str, str] = {}
    for yf_sym in yf_symbols:
        hist = _read_json(s3_client, bucket, f"{CLOSE_HISTORY_PREFIX}{yf_sym}.json")
        if not hist or not hist.get("closes"):
            excluded[yf_sym] = "no_close_history"
            continue
        try:
            tech = _compute_technicals(hist["closes"])
        except Exception as e:  # one bad series must not sink the whole artifact
            logger.warning("[metron_market_data] technicals compute failed for %s: %s", yf_sym, e)
            excluded[yf_sym] = "compute_error"
            continue
        if tech is not None:
            technicals[yf_sym] = tech
            bar_date = _last_bar_date(hist["closes"])
            if bar_date:
                bar_dates[yf_sym] = bar_date
        else:
            excluded[yf_sym] = "short_history"
    coverage = technicals_coverage(
        yf_symbols, technicals, excluded, bar_dates,
        sources=sources, constituents=constituents_set, run_date=run_date,
    )
    artifact = {
        "schema_version": TECHNICALS_SCHEMA_VERSION, "as_of": run_date,
        "source": "computed", "technicals": dict(sorted(technicals.items())),
        "coverage": coverage,
    }
    if not coverage["complete"]:
        logger.warning(
            "[metron_market_data] technicals incomplete (observe, written anyway): "
            "covered %d of %d, floor ratio %s vs %.2f, sources %s",
            coverage["covered"], coverage["denominator"], coverage["floor_ratio"],
            TECHNICALS_COVERAGE_FLOOR, coverage["universe_sources"],
        )
    if not technicals:
        # alpha-engine-config-I10886: an empty payload over a non-empty population is
        # refused, so the previous latest.json stands rather than an empty map that
        # reads as "no technicals exist".
        logger.error(
            "[metron_market_data] technicals: 0 of %d symbols computed — refusing to "
            "publish an empty payload", len(yf_symbols),
        )
        return {"status": "error", "error": "empty technicals payload refused",
                "universe": len(yf_symbols), "technicals": 0, "coverage": coverage}
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN technicals: %d/%d symbols (not written)",
                    len(technicals), len(yf_symbols))
        return {"status": "ok_dry_run", "technicals": len(technicals), "universe": len(yf_symbols)}
    try:
        # alpha-engine-config-I12082: semantic admission at the publish boundary.
        # TECHNICALS enforces (Brian, 2026-10-23): a refusal raises before the
        # write and lands in the except below, so the phase reports error and
        # latest.json stays yesterday's. NOUSERGON_ADMISSION_MODE=shadow overrides.
        from contracts.admission import TECHNICALS, publish_admitted

        publish_admitted(
            lambda: _write_json(s3_client, bucket, f"{TECHNICALS_PREFIX}latest.json", artifact),
            artifact, TECHNICALS, run_date=run_date, population=yf_symbols,
        )
    except Exception as e:  # fail loud to the phase registry
        logger.error("[metron_market_data] technicals write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote technicals for %d/%d symbols", len(technicals), len(yf_symbols))
    return {"status": "ok", "universe": len(yf_symbols), "technicals": len(technicals),
            "complete": coverage["complete"]}


#: covered / (denominator - declared exclusions) a complete technicals publish meets
#: (`data_collection_plan_260914.md` §2 row 2, alpha-engine-config-I10886). OBSERVE:
#: recorded in the artifact and logged, never a refusal, until the owner promotes it.
TECHNICALS_COVERAGE_FLOOR = 0.99

#: Exclusion reasons that are declared, not gaps. ``short_history``: the rating's own
#: vote-skipping rule (too few sessions for any indicator; never a fabricated row).
#: ``metron_unpriceable``: a Metron-only instrument with no close history (401(k) CITs,
#: CUSIPs, CVRs), broker-snapshot-priced in Metron (config#1029). Every other reason
#: counts against the floor.
TECHNICALS_DECLARED_EXCLUSIONS = frozenset({"short_history", "metron_unpriceable"})


def _last_bar_date(closes: list) -> str | None:
    """The date of the newest usable ``[date_iso, close]`` row, or ``None``."""
    for row in reversed(closes or []):
        if isinstance(row, (list, tuple)) and len(row) == 2 and row[1] is not None:
            return str(row[0])[:10]
    return None


def technicals_coverage(
    population: list[str],
    technicals: dict[str, dict],
    excluded: dict[str, str],
    bar_dates: dict[str, str],
    *,
    sources: dict[str, dict],
    constituents: set[str],
    run_date: str,
) -> dict:
    """The ``coverage`` block of ``market_data/technicals/latest.json`` (alpha-engine-config-I10886).

    Says what population the ratings were computed over and whether it was the whole
    one: which universe sources answered, every member that has no rating and why,
    each rated member's newest bar date, and the floor reading. ``complete`` is true
    only when every source answered with members and the floor holds, so a run whose
    constituents never loaded cannot read as complete however many symbols it rated.
    """
    reasons: dict[str, str] = {}
    for sym, reason in excluded.items():
        if reason == "no_close_history" and constituents and sym not in constituents:
            reason = "metron_unpriceable"
        reasons[sym] = reason
    declared = sum(1 for r in reasons.values() if r in TECHNICALS_DECLARED_EXCLUSIONS)
    eligible = len(population) - declared
    covered = len(technicals)
    floor_ratio = round(covered / eligible, 4) if eligible > 0 else None
    expected_sources = ("constituents", "holdings", "watchlist")
    sources_ok = bool(sources) and all(
        (sources.get(name) or {}).get("status") == "ok" for name in expected_sources
    )
    meets_floor = floor_ratio is not None and floor_ratio >= TECHNICALS_COVERAGE_FLOOR
    stale = sorted(sym for sym, d in bar_dates.items() if d < run_date)
    return {
        "available_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "denominator": len(population),
        "covered": covered,
        "declared_exclusions": declared,
        "floor": TECHNICALS_COVERAGE_FLOOR,
        "floor_ratio": floor_ratio,
        "meets_floor": meets_floor,
        "universe_sources": {name: sources.get(name, {"status": "not_reported", "count": 0})
                             for name in expected_sources},
        "complete": sources_ok and meets_floor,
        "excluded": [{"symbol": sym, "reason": reasons[sym]} for sym in sorted(reasons)],
        "bar_dates": dict(sorted(bar_dates.items())),
        "stale": stale,
    }


# ── Security performance (period returns + risk stats — derived from close_history) ──

_MIN_RISK_BARS = 60  # ~3 months of daily closes before annualized risk stats mean anything


def _closes_to_series(closes: list[list]) -> list[tuple[date, float]]:
    """Ascending (bar_date, close) from artifact ``[[date_iso, close], …]`` rows."""
    out: list[tuple[date, float]] = []
    for row in closes:
        if not isinstance(row, (list, tuple)) or len(row) != 2 or row[1] is None:
            continue
        try:
            d, c = date.fromisoformat(str(row[0])), float(row[1])
        except (TypeError, ValueError):
            continue
        if c > 0:
            out.append((d, c))
    return sorted(out, key=lambda t: t[0])


def _sp_daily_returns(closes: list[float]) -> list[float]:
    rets = []
    for i in range(1, len(closes)):
        if closes[i - 1] > 0:
            rets.append(closes[i] / closes[i - 1] - 1.0)
    return rets


def _sp_period_returns(series: list[tuple[date, float]], as_of: date) -> dict[str, float]:
    if len(series) < 2:
        return {}
    last_close = series[-1][1]
    out: dict[str, float] = {}
    for years, label in ((1, "1Y"), (3, "3Y"), (5, "5Y"), (10, "10Y")):
        try:
            start = as_of.replace(year=as_of.year - years)
        except ValueError:
            start = as_of.replace(year=as_of.year - years, day=28)
        ref = next((c for d, c in series if d >= start), None)
        if ref is not None and ref > 0 and series[0][0] <= start:
            out[label] = round(last_close / ref - 1.0, 6)
    return out


def _sp_window_return(series: list[tuple[date, float]], start: date) -> float | None:
    if len(series) < 2 or series[0][0] > start:
        return None
    ref = next((c for d, c in series if d >= start), None)
    last = series[-1][1]
    if ref is None or ref <= 0:
        return None
    return round(last / ref - 1.0, 6)


def _sp_since_prior_close(series: list[tuple[date, float]], start: date) -> float | None:
    """Return from the last close BEFORE ``start`` to the latest close, so a month-to-date
    figure includes the month's first session. None when no close precedes ``start``."""
    if len(series) < 2:
        return None
    ref = next((c for d, c in reversed(series) if d < start), None)
    last = series[-1][1]
    if ref is None or ref <= 0:
        return None
    return round(last / ref - 1.0, 6)


def _sp_year_ago(as_of: date) -> date:
    try:
        return as_of.replace(year=as_of.year - 1)
    except ValueError:
        return as_of.replace(year=as_of.year - 1, day=28)


def _sp_beta_and_vs_spy(
    ticker_series: list[tuple[date, float]], spy_series: list[tuple[date, float]]
) -> tuple[float | None, float | None]:
    spy_by_date = dict(spy_series)
    common = [(d, c, spy_by_date[d]) for d, c in ticker_series if d in spy_by_date]
    if len(common) < _MIN_RISK_BARS:
        return None, None
    t_closes = [c for _, c, _ in common]
    s_closes = [s for _, _, s in common]
    t_rets, s_rets = _sp_daily_returns(t_closes), _sp_daily_returns(s_closes)
    n = min(len(t_rets), len(s_rets))
    if n < _MIN_RISK_BARS or not s_rets:
        return None, None
    t_rets, s_rets = t_rets[:n], s_rets[:n]
    s_mean = sum(s_rets) / n
    t_mean = sum(t_rets) / n
    var = sum((s - s_mean) ** 2 for s in s_rets) / n
    if var <= 0:
        return None, None
    cov = sum((t_rets[i] - t_mean) * (s_rets[i] - s_mean) for i in range(n)) / n
    beta = round(cov / var, 4)
    vs_window = round(
        (t_closes[-1] / t_closes[0] - 1.0) - (s_closes[-1] / s_closes[0] - 1.0), 6
    )
    return beta, vs_window


def _compute_security_performance(
    closes: list[list], *, spy_closes: list[list] | None, as_of: date
) -> dict | None:
    """Period returns + risk stats + beta vs SPY from a close_history series.

    Canonical producer for Metron tearsheet / Holdings LTM — consumers read
    ``market_data/security_performance/latest.json`` and never recompute."""
    from nousergon_lib.quant.riskstats import max_drawdown, sharpe_ratio, sortino_ratio, volatility

    series = _closes_to_series(closes)
    if len(series) < 2:
        return None
    spy_series = _closes_to_series(spy_closes or [])
    period_returns = _sp_period_returns(series, as_of)
    out: dict = {
        "period_returns": period_returns,
        "mtd_pct": _sp_since_prior_close(series, date(as_of.year, as_of.month, 1)),
        "ytd_pct": _sp_window_return(series, date(as_of.year, 1, 1)),
        "ltm_pct": _sp_window_return(series, _sp_year_ago(as_of)),
        "n_bars": len(series),
        "history_from": series[0][0].isoformat(),
    }
    closes_only = [c for _, c in series]
    rets = _sp_daily_returns(closes_only)
    if len(rets) >= _MIN_RISK_BARS:
        span_days = (series[-1][0] - series[0][0]).days or 1
        ppy = len(rets) / (span_days / 365.25)
        vol = volatility(rets, periods_per_year=ppy)
        if vol is not None:
            out["volatility"] = round(vol, 6)
        sharpe = sharpe_ratio(rets, periods_per_year=ppy)
        if sharpe is not None:
            out["sharpe"] = round(sharpe, 4)
        sortino = sortino_ratio(rets, periods_per_year=ppy)
        if sortino is not None:
            out["sortino"] = round(sortino, 4)
        index = [1.0]
        for r in rets:
            index.append(index[-1] * (1.0 + r))
        mdd = max_drawdown(index)
        if mdd is not None:
            out["max_drawdown"] = round(mdd, 6)
        beta, vs_window = _sp_beta_and_vs_spy(series, spy_series)
        out["beta_vs_spy"] = beta
        out["vs_spy_window"] = vs_window
    if spy_series:
        spy_periods = _sp_period_returns(spy_series, as_of)
        if period_returns.get("1Y") is not None and spy_periods.get("1Y") is not None:
            out["vs_spy_1y"] = round(period_returns["1Y"] - spy_periods["1Y"], 6)
    return out


def collect_security_performance(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None,
) -> dict:
    """Write per-symbol performance metrics for Metron (tearsheet + Holdings LTM + markets
    strip), computed from ``close_history`` artifacts already on the spine — **no new fetch**:

        market_data/security_performance/latest.json
            {schema_version, as_of, performance: {yf_symbol: {period_returns, mtd_pct, ytd_pct,
             ltm_pct, volatility, sharpe, sortino, max_drawdown, beta_vs_spy,
             vs_spy_1y, vs_spy_window, n_bars, history_from}}}

    Daily cadence; runs after ``collect_history``. Universe = SP1500 ∪ Metron held/watchlist
    ∪ the index ETF proxies. Fail-soft per symbol."""
    if run_date is None:
        from dates import default_run_date

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    holdings, _ = load_price_derived_universe(bucket, s3_client)
    if not holdings:
        return {"status": "skipped", "reason": "empty price-derived universe", "universe": 0}
    # + the index ETF proxies, so the markets strip gets Day/MTD/YTD/LTM for every index
    # (they are not in SP1500 and are rarely held, so the universe alone missed them).
    yf_symbols = sorted({h["yf_symbol"] for h in holdings} | set(INDEX_PROXY_SYMBOLS))
    as_of = date.fromisoformat(str(run_date)[:10])
    spy_hist = _read_json(s3_client, bucket, f"{CLOSE_HISTORY_PREFIX}{BENCHMARK}.json")
    spy_closes = (spy_hist or {}).get("closes")
    performance: dict[str, dict] = {}
    for yf_sym in yf_symbols:
        hist = _read_json(s3_client, bucket, f"{CLOSE_HISTORY_PREFIX}{yf_sym}.json")
        if not hist or not hist.get("closes"):
            continue
        try:
            perf = _compute_security_performance(hist["closes"], spy_closes=spy_closes, as_of=as_of)
        except Exception as e:
            logger.warning("[metron_market_data] security_performance compute failed for %s: %s", yf_sym, e)
            continue
        if perf is not None:
            performance[yf_sym] = perf
    artifact = {
        "schema_version": SECURITY_PERFORMANCE_SCHEMA_VERSION,
        "as_of": run_date,
        "source": "computed",
        "performance": dict(sorted(performance.items())),
    }
    if dry_run:
        logger.info(
            "[metron_market_data] DRY-RUN security_performance: %d/%d symbols (not written)",
            len(performance), len(yf_symbols),
        )
        return {"status": "ok_dry_run", "performance": len(performance), "universe": len(yf_symbols)}
    try:
        _write_json(s3_client, bucket, f"{SECURITY_PERFORMANCE_PREFIX}latest.json", artifact)
    except Exception as e:
        logger.error("[metron_market_data] security_performance write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info(
        "[metron_market_data] wrote security_performance for %d/%d symbols",
        len(performance), len(yf_symbols),
    )
    return {"status": "ok", "universe": len(yf_symbols), "performance": len(performance)}


# ── Valuation medians (SP1500-broad sector & country peer benchmark) ──────────

# Country-specific iShares MSCI ETFs whose yfinance ``top_holdings`` serve as a
# proxy universe for ex-US large-cap stocks in the country-valuation-medians
# benchmark (metron-ops#222 / Option A — extend yfinance collection). Each ETF's
# top 10 holdings are unioned into the medians universe so a non-US holding
# benchmarks against its actual country peers rather than the SP1500-only
# (US-domiciled) default that leaves non-US country buckets thin or empty.
#
# Selected symbols cover the majority of MSCI EAFE developed-market weight by
# market cap. Fail-soft per ETF: a ticker that yfinance can't resolve makes no
# contribution; a country whose ETF is temporarily unreachable falls back to
# whatever the held universe provides that country.
_EAFE_COUNTRY_ETFS: dict[str, str] = {
    "EWJ": "Japan",
    "EWU": "United Kingdom",
    "EWG": "Germany",
    "EWQ": "France",
    "EWL": "Switzerland",
    "EWA": "Australia",
    "EWC": "Canada",
    "EWH": "Hong Kong",
    "EIS": "Israel",
}


def _eafe_tickers() -> set[str]:
    """Derive an ex-US large-cap proxy ticker set from country-ETF top holdings.

    Reads the top 10 holdings of each country-specific iShares MSCI ETF in
    ``_EAFE_COUNTRY_ETFS`` via yfinance ``funds_data.top_holdings`` — ~9 ETFs →
    ~90 stock tickers across the major developed-market countries the MSCI EAFE
    index represents. These supplement the SP1500-broad medians universe so a
    non-US holding's country-median benchmark draws from a meaningful set of
    country peers rather than falling through to the US-domiciled-only default.

    Fail-soft per ETF: a transient yfinance miss on one country degrades to
    whatever subset was successfully fetched; all failures return ``set()`` (no
    ex-US contribution, logged). Never raises.

    yfinance alone is the entire data path (Option A mandate — no new provider,
    no paid feed). The top-holdings data is the same source the existing
    ``yf.Ticker(sym).info`` fetcher reads; the ~9 light-weight fund_data calls
    (~2 s each, sequential rate-limited) add negligible latency to the weekly
    valuation-medians pass compared to the per-ticker ~900-name info fan-out.
    """
    import yfinance as yf

    result: set[str] = set()
    n_success = 0
    for etf, country in sorted(_EAFE_COUNTRY_ETFS.items()):
        try:
            th = call_yahoo(
                lambda etf=etf: yf.Ticker(etf).funds_data.top_holdings,
                label=f"funds_data[{etf}]", is_empty=lambda h: h is None or len(h) == 0,
            )
            if th is not None and len(th) > 0:
                symbols = {str(s).strip() for s in th.index if s and str(s).strip()}
                result.update(symbols)
                n_success += 1
                logger.info(
                    "[metron_market_data] eafe_tickers: %d tickers from %s (%s)",
                    len(symbols), etf, country,
                )
            else:
                logger.warning(
                    "[metron_market_data] eafe_tickers: empty holdings for %s (%s)",
                    etf, country,
                )
        except Exception as e:  # noqa: BLE001 — fail-soft per ETF; one country's miss degrades to the rest
            logger.warning(
                "[metron_market_data] eafe_tickers: failed to fetch %s (%s): %s",
                etf, country, e,
            )

    if result:
        logger.info(
            "[metron_market_data] eafe_tickers: %d total tickers from %d/%d country ETFs",
            len(result), n_success, len(_EAFE_COUNTRY_ETFS),
        )
    else:
        logger.warning(
            "[metron_market_data] eafe_tickers: no tickers fetched — ex-US country "
            "medians will fall back to the current SP1500-only benchmark",
        )
    return result


# camelCase yfinance .info key → snake_case median output field (the consumer maps these
# 1:1 to the per-holding multiple, so band and row are directly comparable).
_MEDIAN_OUT_NAME = {
    "trailingPE": "trailing_pe", "forwardPE": "forward_pe", "priceToBook": "price_to_book",
    "priceToSalesTrailing12Months": "price_to_sales", "enterpriseToEbitda": "ev_ebitda",
    "dividendYield": "dividend_yield",
}
# A sector/country bucket below this many members is statistically too thin to be a
# benchmark — it's still emitted (with its honest `n`) so the consumer can choose to
# suppress it, never silently dropped.
_MEDIAN_MIN_BUCKET = 3


@_yf_quiet
def _yfinance_valuation(yf_symbols: list[str]) -> dict[str, dict]:
    """Per-symbol valuation multiples + GICS sector + country of domicile via
    ``yf.Ticker(sym).info`` → ``{yf_symbol: {key: value, …, "sector": …, "country": …}}``
    over ``VALUATION_MEDIAN_KEYS``. Same source + units as ``_yfinance_fundamentals`` so the
    median band and the per-holding row are apples-to-apples. Fail-soft per symbol."""
    try:
        import yfinance as yf
    except ImportError:  # pragma: no cover
        return {}
    out: dict[str, dict] = {}
    for i, sym in enumerate(yf_symbols):
        if i > 0 and i % _YFINANCE_BATCH_SIZE == 0:
            time.sleep(_YFINANCE_BATCH_DELAY)  # rate-limit courtesy on the ~900-name pass
        try:
            info = yahoo_info(sym, yf_module=yf)
        except YahooAuthError:
            raise
        except Exception as e:
            logger.warning("[metron_market_data] valuation fetch failed for %s: %s", sym, e)
            continue
        row = {k: info[k] for k in VALUATION_MEDIAN_KEYS if info.get(k) is not None}
        sector, country = info.get("sector"), info.get("country")
        if sector:
            row["sector"] = sector
        if country:
            row["country"] = country
        if row:
            out[sym] = row
    logger.info("[metron_market_data] valuation: %d/%d symbols covered", len(out), len(yf_symbols))
    _log_yf_coverage("valuation", yf_symbols, out)
    return out


def _default_medians_universe(bucket: str, s3_client: Any) -> list[str]:
    """The broad benchmark universe = SP1500 ∪ Metron held/watchlist ∪ EAFE proxy.

    SP1500 and the Metron universe are loaded from S3 via ``load_price_derived_universe``
    (fail-soft to empty). The EAFE proxy tickers are derived live from country-ETF top
    holdings (``_eafe_tickers``, fail-soft to empty) — a yfinance-only extension that
    fills the ex-US large-cap gap in ``by_country`` medians (metron-ops#222)."""
    holdings, _ = load_price_derived_universe(bucket, s3_client)
    sp1500_symbols = {h["yf_symbol"] for h in holdings}
    eafe = _eafe_tickers()
    all_symbols = sorted(sp1500_symbols | eafe)
    if eafe:
        logger.info(
            "[metron_market_data] medians universe: %d SP1500 ∪ %d EAFE proxy = %d total",
            len(sp1500_symbols), len(eafe), len(all_symbols),
        )
    return all_symbols


def _grouped_medians(rows: list[dict], group_key: str) -> dict[str, dict]:
    """Median of each multiple per ``group_key`` (``"sector"`` | ``"country"``) value, plus
    the member count ``n``. A multiple's median uses only finite, > 0 samples (a negative /
    zero P/E is meaningless, not a data point); a bucket missing a multiple omits that field
    rather than emitting a fabricated value."""
    import statistics

    buckets: dict[str, list[dict]] = {}
    for r in rows:
        g = r.get(group_key)
        if g:
            buckets.setdefault(str(g), []).append(r)
    out: dict[str, dict] = {}
    for g, members in buckets.items():
        entry: dict = {"n": len(members)}
        for in_key, out_key in _MEDIAN_OUT_NAME.items():
            samples = []
            for m in members:
                v = m.get(in_key)
                try:
                    v = float(v)
                except (TypeError, ValueError):
                    continue
                if v == v and v not in (float("inf"), float("-inf")) and v > 0:
                    samples.append(v)
            if samples:
                entry[out_key] = round(statistics.median(samples), 4)
        out[g] = entry
    return dict(sorted(out.items()))


def collect_valuation_medians(
    *, bucket: str = DEFAULT_BUCKET, run_date: str | None = None, dry_run: bool = False,
    s3_client: Any = None, valuation_source: ValuationSource | None = None,
    universe_source: MediansUniverseSource | None = None,
) -> dict:
    """Write the SP1500-broad sector & country median-multiple benchmark for Metron's
    Holdings "by sector → country" bands (metron Holdings metrics):

        market_data/valuation_medians/latest.json
            {schema_version, as_of, source: "yfinance",
             by_sector:  {sector:  {trailing_pe, forward_pe, price_to_book, price_to_sales,
                                    ev_ebitda, dividend_yield, n}},
             by_country: {country: {…same…}}}

    Weekly cadence (medians of ~900 names move quarterly). A derived AGGREGATE — emits only
    medians + member counts, never per-ticker rows. Injectable sources/S3 for tests; hard-
    fails (no silent zero artifact) if the universe pass returns nothing usable."""
    if run_date is None:
        from dates import default_run_date

        run_date = default_run_date()
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    universe = (
        universe_source() if universe_source is not None
        else _default_medians_universe(bucket, s3_client)
    )
    if not universe:
        return {"status": "skipped", "reason": "empty medians universe", "universe": 0}
    rows_by_sym = (valuation_source or _yfinance_valuation)(universe)
    rows = list(rows_by_sym.values())
    if not rows:  # no-silent-fails: an empty pass is an error, not a blank artifact
        logger.error("[metron_market_data] valuation medians: 0/%d symbols covered", len(universe))
        return {"status": "error", "error": "valuation pass returned no usable rows",
                "universe": len(universe)}
    by_sector = _grouped_medians(rows, "sector")
    by_country = _grouped_medians(rows, "country")
    artifact = {
        "schema_version": VALUATION_MEDIANS_SCHEMA_VERSION, "as_of": run_date,
        "source": "yfinance", "by_sector": by_sector, "by_country": by_country,
    }
    if dry_run:
        logger.info("[metron_market_data] DRY-RUN valuation medians: %d sectors, %d countries "
                    "from %d/%d symbols (not written)",
                    len(by_sector), len(by_country), len(rows), len(universe))
        return {"status": "ok_dry_run", "sectors": len(by_sector),
                "countries": len(by_country), "covered": len(rows), "universe": len(universe)}
    try:
        _write_json(s3_client, bucket, f"{VALUATION_MEDIANS_PREFIX}latest.json", artifact)
    except Exception as e:  # fail loud to the phase registry
        logger.error("[metron_market_data] valuation medians write failed: %s", e)
        return {"status": "error", "error": str(e)}
    logger.info("[metron_market_data] wrote valuation medians: %d sectors + %d countries "
                "from %d/%d symbols", len(by_sector), len(by_country), len(rows), len(universe))
    return {"status": "ok", "universe": len(universe), "covered": len(rows),
            "sectors": len(by_sector), "countries": len(by_country)}


# NYSE early-close days (1:00 PM ET close): day after Thanksgiving, and Christmas
# Eve / July 3 when they fall on a weekday. Source: nyse.com/markets/hours-calendars.
# Holidays themselves come from nousergon_lib.trading_calendar.NYSE_HOLIDAYS (the
# fleet-canonical set, maintained through 2030). Lift this early-close set into
# nousergon_lib.trading_calendar on second adoption per the
# lift-invariants-after-second-recurrence rule.
NYSE_EARLY_CLOSES: set = {
    # 2026
    date(2026, 11, 27),  # day after Thanksgiving
    date(2026, 12, 24),  # Christmas Eve (Thursday)
    # 2027
    date(2027, 11, 26),  # day after Thanksgiving
    date(2027, 12, 23),  # day before observed Christmas (Dec 24 = observed holiday)
    # 2028
    date(2028, 7, 3),    # day before Independence Day (Monday)
    date(2028, 11, 24),  # day after Thanksgiving
    # 2029
    date(2029, 7, 3),    # day before Independence Day (Tuesday)
    date(2029, 11, 23),  # day after Thanksgiving
    date(2029, 12, 24),  # Christmas Eve (Monday)
    # 2030
    date(2030, 7, 3),    # day before Independence Day (Wednesday)
    date(2030, 11, 29),  # day after Thanksgiving
    date(2030, 12, 24),  # Christmas Eve (Tuesday)
}
_SESSION_MARGIN_MIN = 5  # minutes of slack either side of the official session


def in_us_market_window(now: datetime | None = None) -> bool:
    """True inside the actual NYSE session (±5 min margin), in exchange time.

    Exchange-calendar gating: weekends and NYSE holidays via the fleet-canonical
    ``nousergon_lib.trading_calendar.is_trading_day``; the session is 9:30 ET →
    16:00 ET (13:00 ET on ``NYSE_EARLY_CLOSES`` half-days), evaluated in
    America/New_York so DST is handled exactly — no widened-UTC heuristic."""
    from zoneinfo import ZoneInfo

    from nousergon_lib.trading_calendar import is_trading_day

    now = now or datetime.now(timezone.utc)
    et = now.astimezone(ZoneInfo("America/New_York"))
    if not is_trading_day(et.date()):
        return False
    close_hm = (13, 0) if et.date() in NYSE_EARLY_CLOSES else (16, 0)
    open_min = 9 * 60 + 30 - _SESSION_MARGIN_MIN
    close_min = close_hm[0] * 60 + close_hm[1] + _SESSION_MARGIN_MIN
    return open_min <= et.hour * 60 + et.minute <= close_min


# The (opt-in) demand gate: Metron's web layer touches this key while the app is
# actively being used (throttled heartbeat — see metron api/services/data_spine.py).
# When the gate is ON (``require_heartbeat=True``, set for a multi-tenant deployment via
# the ``--require-heartbeat`` flag) the producer fetches ONLY while the heartbeat is fresh,
# so a closed app costs zero quote fetches. The gate is OFF by default: on the single-tenant
# owner build the strip is 4 globally-shared ETF symbols + a small held universe — one fetch
# serves everyone — so we keep it warm every session tick rather than inflict a multi-minute
# cold-start (a frozen morning quote) on the owner every time the app has been idle >10 min.
# Re-enable before multi-tenant by adding ``--require-heartbeat`` to the systemd unit.
UI_HEARTBEAT_KEY = "metron/ui_heartbeat.json"
HEARTBEAT_FRESH_SECONDS = 600  # 10 min — two missed 5-min ticks ends the session


def metron_app_active(bucket: str, s3_client: Any, now: datetime | None = None) -> bool:
    """True when Metron's UI heartbeat exists and is fresh (see ``UI_HEARTBEAT_KEY``).
    Fail-soft on read errors → inactive (the artifact just goes stale; the consumer
    shows staleness honestly via ``as_of_utc``)."""
    now = now or datetime.now(timezone.utc)
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=UI_HEARTBEAT_KEY)
        ts = json.loads(obj["Body"].read()).get("ts", "")
        beat = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        return (now - beat).total_seconds() <= HEARTBEAT_FRESH_SECONDS
    except Exception as e:  # missing key, parse error, no creds — all mean "not active"
        logger.info("[metron_market_data] no fresh UI heartbeat (%s) — app inactive", e)
        return False


def _flag_suspect_quotes(quotes: dict[str, dict]) -> int:
    """Flag (never drop) any quote moving >40% vs prior close — almost always a bad
    scrape or an unadjusted corporate action, not a real move. Marks ``suspect: true``
    in place (no fabrication: the consumer renders a warning, not a wild P&L leg) and
    returns the count flagged."""
    n_suspect = 0
    for q in quotes.values():
        prev = q.get("prev_close") or 0.0
        if prev and abs(q.get("last", prev) / prev - 1.0) > 0.40:
            q["suspect"] = True
            n_suspect += 1
    return n_suspect


# Cross-source scale-coherence bounds (metron-ops#159 — MARUY intraday quote landed at
# 30.17 against a settled EOD close of 308.40, a 10.2:1 ADR-ratio-scale divergence). The
# >40% move guard above compares a quote only to ITS OWN prior tick from the SAME
# yfinance intraday pull — so when yfinance's live quote and its own recent-session bars
# both silently shift onto a new scale together (an ADR ratio change the live feed picked
# up that the settled-close run, fetched at a different time, hasn't), `last` and
# `prev_close` agree with EACH OTHER and the move guard sees nothing wrong. Mirrors
# metron's consumer-side guard (api/services/intraday.py `_COHERENCE_RATIO_BOUNDS`) but
# runs at the SOURCE against THIS producer's own settled ``eod_closes`` artifact, so a
# wrong-scale quote is flagged for every consumer of the spine, not just Metron.
_SCALE_COHERENCE_RATIO_BOUNDS = (0.5, 2.0)


def _flag_scale_incoherent_quotes(quotes: dict[str, dict], eod_closes: dict[str, dict]) -> int:
    """Flag (never drop) any quote whose implied move vs THIS producer's own settled EOD
    close (``eod_closes``, the ``market_data/eod_closes/latest.json`` artifact this module
    also publishes) falls outside ``_SCALE_COHERENCE_RATIO_BOUNDS`` — a real single-session
    move that large is rare enough that it's overwhelmingly a wrong-scale quote (ADR ratio
    change, pence-vs-pounds, symbol collision). Symbols with no settled close on file are
    skipped (nothing to cross-check against). Marks ``suspect: true`` in place and returns
    the count newly flagged (a quote already suspect from the move guard isn't double
    counted)."""
    n_suspect = 0
    lo, hi = _SCALE_COHERENCE_RATIO_BOUNDS
    for sym, q in quotes.items():
        eod = eod_closes.get(sym)
        settled = (eod or {}).get("close")
        last = q.get("last")
        if not settled or last is None:
            continue
        ratio = last / settled
        if not (lo <= ratio <= hi):
            already = q.get("suspect", False)
            q["suspect"] = True
            if not already:
                n_suspect += 1
    return n_suspect


def _with_provisional_bar(closes: list, session_date: str, last: float) -> list:
    """Ascending ``[[date_iso, close], …]`` (as published under
    ``CLOSE_HISTORY_PREFIX``) with today's intraday ``last`` appended as a provisional
    bar for ``session_date`` — REPLACING an existing bar already dated ``session_date``
    (the EOD collector racing this run and writing today's settled close first) rather
    than duplicating it. Never mutates the input. A ``session_date`` behind the
    published history's last bar is stale/out-of-order input — dropped rather than
    inserted, since ``compute_technical_rating`` assumes strictly ascending order."""
    out = [list(c) for c in closes if isinstance(c, (list, tuple)) and len(c) == 2]
    if not out:
        return [[session_date, last]]
    if out[-1][0] == session_date:
        out[-1] = [session_date, last]
    elif out[-1][0] < session_date:
        out.append([session_date, last])
    # else: session_date is behind the last published bar — drop (stale input).
    return out


def _compute_intraday_ratings(
    s3_client: Any, bucket: str, quotes: dict[str, dict],
) -> dict[str, dict]:
    """Per-held-symbol technical rating from ``close_history`` (already published daily
    by this module) plus the JUST-FETCHED intraday quote as a provisional same-dated bar
    (metron-ops#293) — no new vendor fetch. Only symbols with a usable quote (``last`` +
    ``session_date`` present) are attempted; a symbol with no/too-short close_history
    yields no rating (omitted, never fabricated) — mirrors ``collect_technicals``'s
    per-symbol fail-soft."""
    import pandas as pd

    from features.feature_engineer import compute_technical_rating

    ratings: dict[str, dict] = {}
    for yf_sym, q in sorted(quotes.items()):
        last = q.get("last")
        session_date = q.get("session_date")
        if last is None or not session_date:
            continue
        hist = _read_json(s3_client, bucket, f"{CLOSE_HISTORY_PREFIX}{yf_sym}.json")
        if not hist or not hist.get("closes"):
            continue
        try:
            augmented = _with_provisional_bar(hist["closes"], session_date, float(last))
            closes = pd.Series(
                [float(c[1]) for c in augmented if c[1] is not None], dtype="float64"
            )
            rating = compute_technical_rating(closes)
        except Exception as e:  # one bad series must not sink the whole artifact
            logger.warning("[metron_market_data] intraday rating failed for %s: %s", yf_sym, e)
            continue
        if rating is None:
            continue
        rating = dict(rating)
        rating["price"] = float(last)
        rating["bar_date"] = session_date
        rating["basis"] = "intraday"
        ratings[yf_sym] = rating
    return ratings


def collect_intraday(
    *, bucket: str = DEFAULT_BUCKET, dry_run: bool = False, s3_client: Any = None,
    intraday_source: IntradaySource | None = None, force: bool = False,
    now: datetime | None = None, require_heartbeat: bool = False,
) -> dict:
    """Write the intraday-quotes artifact for Metron's held universe + the major-index
    proxies (config#1023 — the 15-minute Today-view feed + the Overview markets strip,
    consumed by metron-ops#23):

        market_data/intraday/latest.json
            {schema_version, as_of_utc, source: "yfinance_delayed",
             quotes:       {yf_symbol: {last, open, prev_close, session_date, prev_session_date, currency}},
             indices:      {etf_symbol: {last, open, prev_close, session_date, prev_session_date, currency}},
             fund_proxies: {etf_symbol: {last, open, prev_close, session_date, prev_session_date, currency}}}

        market_data/intraday/technical_ratings.json (metron-ops#293)
            {schema_version, as_of_utc, quote_as_of_utc, source: "computed_intraday",
             ratings: {yf_symbol: {score, label, ma_score, osc_score, n_buy, n_neutral,
             n_sell, n_votes, price, bar_date, basis: "intraday"}}}

    ``ratings`` is derived from the held-universe ``quotes`` this same call just fetched
    (never a new vendor call): each symbol's published ``close_history`` gets today's
    ``last`` appended/replacing a same-dated bar, then re-rated via
    ``features.feature_engineer.compute_technical_rating`` (see
    ``_compute_intraday_ratings``). Only symbols with a usable quote are emitted; a
    symbol with no/insufficient close_history is omitted, never fabricated. Written
    ALONGSIDE ``market_data/intraday/latest.json`` in the same call — both are refreshed
    on the same cadence and share the same ``as_of_utc``.

    ``last`` is ~15-min delayed. Runs every 5 min via a systemd timer on the trading box
    (infrastructure/systemd/metron-intraday.timer), gated on the NYSE session window
    (exchange calendar incl. half-days). When ``require_heartbeat`` (the multi-tenant
    demand gate — OFF by default, see ``UI_HEARTBEAT_KEY``) it ALSO gates on a fresh Metron
    UI heartbeat so a closed app costs zero fetches; OFF, it stays warm every session tick
    so the owner never sees a frozen morning quote after the app was idle. Outside the
    market window it returns ``skipped`` without fetching (``force`` overrides every gate,
    for manual runs). The major-index ETF proxies (``INDEX_PROXY_SYMBOLS``) are market
    context — fetched every run regardless of the held universe, so a brand-new account
    still gets the markets strip. A quote moving >40% vs prior close carries
    ``suspect: true`` (flagged, never dropped); a held quote whose scale disagrees with
    this producer's own settled EOD close (metron-ops#159) is flagged the same way, even
    when the move guard alone would miss it (see ``_flag_scale_incoherent_quotes``).
    Single ``latest.json`` key — consumers see staleness via ``as_of_utc``. Injectable
    source/S3 for tests."""
    if not force and not in_us_market_window(now):
        return {"status": "skipped", "reason": "outside US market window"}
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    if require_heartbeat and not force and not metron_app_active(bucket, s3_client, now):
        return {"status": "skipped", "reason": "metron app inactive (no fresh UI heartbeat)"}
    fetch = intraday_source or _yfinance_intraday

    # Held-universe quotes (may be empty — a brand-new account still gets the index strip).
    holdings, _ = load_metron_universe(bucket, s3_client)
    ccy_by_yf = {h["yf_symbol"]: h["currency"] for h in holdings}
    quotes = fetch(sorted(ccy_by_yf)) if ccy_by_yf else {}
    for sym, q in quotes.items():
        q["currency"] = ccy_by_yf.get(sym, "USD")

    # Major-index ETF proxies — market context, always fetched (independent of holdings).
    indices = fetch(list(INDEX_PROXY_SYMBOLS))
    for q in indices.values():
        q["currency"] = BASE_CURRENCY

    # Fund-proxy ETF quotes — the same-day move that estimates a late-striking mutual fund's
    # return (metron fund_proxy.py). Kept in a DEDICATED map (not `indices`, which is the 4
    # headline-index proxies) so the consumer has one clean source for every proxy and IXUS
    # never reads as a headline index. Always fetched, independent of holdings.
    fund_proxies = fetch(list(FUND_PROXY_ETFS))
    for q in fund_proxies.values():
        q["currency"] = BASE_CURRENCY

    n_suspect = _flag_suspect_quotes(quotes) + _flag_suspect_quotes(indices) + _flag_suspect_quotes(fund_proxies)
    if n_suspect:
        logger.warning("[metron_market_data] %d intraday quote(s) flagged suspect (>40%% vs prev close)", n_suspect)

    # Cross-source scale-coherence check (metron-ops#159): compare each held quote against
    # THIS producer's own settled EOD close (already published, so no extra fetch). Fail-soft
    # — a missing/unreadable eod_closes artifact just skips the check (nothing to flag yet).
    eod_closes = (_read_json(s3_client, bucket, f"{CLOSES_PREFIX}latest.json") or {}).get("closes", {})
    n_scale_suspect = _flag_scale_incoherent_quotes(quotes, eod_closes)
    if n_scale_suspect:
        logger.warning(
            "[metron_market_data] %d intraday quote(s) flagged suspect (scale-incoherent vs settled close)",
            n_scale_suspect,
        )
    artifact = {
        "schema_version": INTRADAY_SCHEMA_VERSION,
        "as_of_utc": (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "yfinance_delayed",
        "quotes": dict(sorted(quotes.items())),
        "indices": dict(sorted(indices.items())),
        "fund_proxies": dict(sorted(fund_proxies.items())),
    }
    # An EMPTY fetch is a failed run, and writing it destroys the last good one.
    #
    # `indices` and `fund_proxies` come from fixed non-empty constants and are
    # fetched unconditionally, so zero of them is never a legitimate state --
    # unlike `quotes`, which is legitimately empty for an account holding
    # nothing. That asymmetry is what makes this a precise assertion rather than
    # a heuristic on volume.
    #
    # Observed live 2026-07-29: `yfinance` was absent from the box's venv, so
    # every `_yfinance_*` helper took its `except ImportError -> return {}`
    # branch, logged a warning, and the run reported
    # `{'status': 'ok', 'quotes': 0, 'indices': 0, 'fund_proxies': 0}` while
    # OVERWRITING latest.json with a 126-byte artifact containing no quotes at
    # all. The producer replaced good data with nothing and called it success.
    # Every ImportError branch is marked `# pragma: no cover - yfinance/pandas
    # are prod deps`, which is exactly the assumption that broke; this is the
    # assertion the pragma was standing in for.
    #
    # Refuse before the write, not after: a consumer reading a stale as_of_utc
    # can tell the feed is old, but one reading a fresh timestamp over an empty
    # body cannot tell anything is wrong.
    if not indices or not fund_proxies:
        missing = [n for n, v in (("indices", indices), ("fund_proxies", fund_proxies)) if not v]
        logger.error(
            "[metron_market_data] intraday fetch returned NOTHING for %s -- these come "
            "from fixed symbol lists and can never be legitimately empty. Refusing to "
            "overwrite %slatest.json with an empty artifact. Check that yfinance and "
            "pandas are importable in this interpreter.",
            " and ".join(missing), INTRADAY_PREFIX,
        )
        return {"status": "error", "error": f"empty intraday fetch for {','.join(missing)}",
                "quotes": len(quotes), "indices": len(indices),
                "fund_proxies": len(fund_proxies)}

    # Technical ratings (metron-ops#293) — derived from the `quotes` just fetched above,
    # no new vendor call. Computed even when `quotes` is empty (yields `{}`) so the
    # artifact always reflects this run rather than silently reusing a stale one.
    ratings = _compute_intraday_ratings(s3_client, bucket, quotes)
    as_of_utc = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
    ratings_artifact = {
        "schema_version": TECHNICAL_RATINGS_SCHEMA_VERSION,
        "as_of_utc": as_of_utc,
        # Same fetch, so the quote timestamp and the rating-run timestamp coincide.
        "quote_as_of_utc": as_of_utc,
        "source": "computed_intraday",
        "ratings": dict(sorted(ratings.items())),
    }

    if dry_run:
        logger.info(
            "[metron_market_data] DRY-RUN intraday: %d quotes, %d indices, %d fund-proxies, "
            "%d ratings (not written)",
            len(quotes), len(indices), len(fund_proxies), len(ratings),
        )
        return {"status": "ok_dry_run", "quotes": len(quotes), "indices": len(indices),
                "fund_proxies": len(fund_proxies), "ratings": len(ratings)}
    try:
        _write_json(s3_client, bucket, f"{INTRADAY_PREFIX}latest.json", artifact)
    except Exception as e:  # fail loud — the timer unit's journal + freshness scan record it
        logger.error("[metron_market_data] intraday write failed: %s", e)
        return {"status": "error", "error": str(e)}
    try:
        _write_json(s3_client, bucket, TECHNICAL_RATINGS_KEY, ratings_artifact)
    except Exception as e:  # fail loud — quotes already wrote; ratings failing must not be silent
        logger.error("[metron_market_data] technical_ratings write failed: %s", e)
        return {"status": "error", "error": str(e), "quotes": len(quotes),
                "indices": len(indices), "fund_proxies": len(fund_proxies)}
    logger.info(
        "[metron_market_data] wrote %d intraday quotes + %d indices + %d fund-proxies + %d ratings",
        len(quotes), len(indices), len(fund_proxies), len(ratings),
    )
    return {"status": "ok", "universe": len(holdings), "quotes": len(quotes),
            "indices": len(indices), "fund_proxies": len(fund_proxies), "ratings": len(ratings)}


def _record_intraday_run(ctx: run_manifest.UnitRun, bucket: str, result: dict) -> None:
    """Record what this D37 run read and published, with measured counts.

    The two keys the descriptor declares are recorded separately: the quotes
    artifact's ``rows_out`` is the number of quote records actually in it (held
    quotes + index proxies + fund proxies — the same counts the collector
    already returns), and the ratings artifact's is the number of rated
    symbols. Both are the collector's OWN measurements, never a 0 standing in
    for an unreported count (`data_collection_plan_260914.md` §2 row 6).
    """
    ctx.record_input(f"s3://{bucket}/{HOLDINGS_UNIVERSE_KEY}")
    ctx.record_input(f"s3://{bucket}/{CLOSES_PREFIX}latest.json")

    quotes = int(result.get("quotes") or 0)
    indices = int(result.get("indices") or 0)
    fund_proxies = int(result.get("fund_proxies") or 0)
    ctx.rows_in = quotes + indices + fund_proxies
    ctx.record_output(
        f"{INTRADAY_PREFIX}latest.json",
        rows_out=quotes + indices + fund_proxies,
        schema_version=str(INTRADAY_SCHEMA_VERSION),
    )
    ctx.record_output(
        TECHNICAL_RATINGS_KEY,
        rows_out=int(result.get("ratings") or 0),
        schema_version=str(TECHNICAL_RATINGS_SCHEMA_VERSION),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m collectors.metron_market_data", description=__doc__)
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--date", default=None, help="run date YYYY-MM-DD (default: today UTC)")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--history", action="store_true", help="also write close/FX history artifacts")
    parser.add_argument("--reference", action="store_true", help="also write sectors/earnings artifacts")
    parser.add_argument("--macro", action="store_true", help="also write the macro-indicators artifact")
    parser.add_argument("--fundamentals", action="store_true", help="also write the tearsheet-fundamentals artifact")
    parser.add_argument("--analyst", action="store_true", help="also write the consensus-research artifact (free sources)")
    parser.add_argument("--sentiment", action="store_true", help="also write the news-sentiment artifact (held-universe slice of news_aggregates_daily)")
    parser.add_argument("--only-intraday", action="store_true",
                        help="write ONLY the intraday-quotes artifact (the 5-min timer entry; "
                             "no-op outside the NYSE session unless --force)")
    parser.add_argument("--require-heartbeat", action="store_true",
                        help="ALSO gate --only-intraday on a fresh Metron UI heartbeat (the "
                             "multi-tenant demand gate — OFF by default so the single-tenant owner "
                             "build stays warm every session tick)")
    parser.add_argument("--force", action="store_true",
                        help="bypass the market-window AND app-heartbeat gates for --only-intraday")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if args.only_intraday:
        # ONE `data_run_manifest.v1` per 5-minute tick of metron-intraday.timer
        # (`data_collection_plan_260914.md` §2 row 7; alpha-engine-config-I10810).
        # The timer fires every 5 minutes around the clock and the collector
        # gates each tick on the NYSE session, so MOST ticks are off-session
        # no-ops. Those are recorded as `not_applicable`, not skipped silently:
        # a unit whose non-runs leave no record is indistinguishable from a unit
        # that stopped running, which is the defect the run record exists to
        # end. It is also why D37's descriptor declares a retention for its
        # manifest prefix — ~288 records per day, not ~1.
        captured: dict = {}

        def _intraday_body(run_ctx: run_manifest.UnitRun) -> dict:
            intra = collect_intraday(bucket=args.bucket, dry_run=args.dry_run, force=args.force,
                                     require_heartbeat=args.require_heartbeat)
            captured["result"] = intra
            status = intra.get("status")
            if status == "skipped":
                # `collect_intraday` has exactly two skip reasons in source
                # today (alpha-engine-config-I10831, corrected 2026-09-15 —
                # matched against nousergon_lib.run_manifest's own per-member
                # definitions, not guessed):
                #
                # * "outside US market window" — the NYSE-session gate. A
                #   clock fact: the lib's `outside_session_window` docstring
                #   names this exact shape ("a 5-minute intraday timer gated
                #   to NYSE market hours ... this tick landed outside it").
                # * "metron app inactive (no fresh UI heartbeat)" — the
                #   `--require-heartbeat` demand gate. This unit's systemd
                #   ExecStart (metron-intraday.service) does NOT pass
                #   `--require-heartbeat`, so this reason is unreachable in
                #   production today; it is also not a clock fact, so it does
                #   not belong under `outside_session_window` either.
                #
                # An unrecognized/unreachable reason fails loud rather than
                # being defaulted to a member whose definition does not match.
                skip_reason = str(intra.get("reason") or "")
                if skip_reason != "outside US market window":
                    raise RuntimeError(
                        f"D37 intraday collector returned status=skipped with an "
                        f"unclassified reason {skip_reason!r} — no "
                        "nousergon_lib.run_manifest.NOT_APPLICABLE_REASONS member has "
                        "been matched to this cause. Classify it explicitly against "
                        "the lib's own per-member definitions rather than defaulting "
                        "(alpha-engine-config-I10831)."
                    )
                raise run_manifest.NotApplicable("outside_session_window", skip_reason)
            _record_intraday_run(run_ctx, args.bucket, intra)
            if status not in ("ok", "ok_dry_run"):
                # A non-ok collector status has FAILED — recorded as such while
                # the caller's exit-code contract stays exactly what it was
                # (`observability-policy` §3.1).
                # alpha-engine-config-I10941: bounded + elided rather than a
                # raw f-string of `intra` — the same shape that truncated the
                # actual cause out of the 2026-09-16 morning_enrich shadow
                # failure's manifest.
                raise run_units.EntryRunFailed(
                    run_units.describe_mode_failure("collect_intraday", intra), value=intra,
                )
            return intra

        run_units.recorded_entry(
            "D37",
            _intraday_body,
            trigger="scheduled",
            # `default_session_date()`, NOT `default_run_date()`: this is an
            # in-session write (a 5-minute intraday tick), and the manifest
            # must key on the session `now` falls WITHIN, not the last one
            # that has fully closed — see the function's own docstring
            # (alpha-engine-config-I10810).
            trading_day=args.date or default_session_date(),
            bucket=args.bucket,
            write=not args.dry_run,
        )
        intra = captured["result"]
        logger.info("[metron_market_data] intraday done: %s", intra)
        return 0 if intra.get("status") in ("ok", "ok_dry_run", "skipped") else 1
    result = collect(bucket=args.bucket, run_date=args.date, dry_run=args.dry_run)
    logger.info("[metron_market_data] latest done: %s", result)
    ok = result.get("status") in ("ok", "ok_dry_run", "skipped")
    if args.history:
        hist = collect_history(bucket=args.bucket, run_date=args.date, dry_run=args.dry_run)
        logger.info("[metron_market_data] history done: %s", hist)
        ok = ok and hist.get("status") in ("ok", "ok_dry_run", "skipped")
    if args.reference:
        ref = collect_reference(bucket=args.bucket, run_date=args.date, dry_run=args.dry_run)
        logger.info("[metron_market_data] reference done: %s", ref)
        ok = ok and ref.get("status") in ("ok", "ok_dry_run", "skipped")
    if args.macro:
        mac = collect_macro(bucket=args.bucket, run_date=args.date, dry_run=args.dry_run)
        logger.info("[metron_market_data] macro done: %s", mac)
        ok = ok and mac.get("status") in ("ok", "ok_dry_run", "skipped")
    if args.fundamentals:
        fund = collect_fundamentals(bucket=args.bucket, run_date=args.date, dry_run=args.dry_run)
        logger.info("[metron_market_data] fundamentals done: %s", fund)
        ok = ok and fund.get("status") in ("ok", "ok_dry_run", "skipped")
    if args.analyst:
        ana = collect_analyst(bucket=args.bucket, run_date=args.date, dry_run=args.dry_run)
        logger.info("[metron_market_data] analyst done: %s", ana)
        ok = ok and ana.get("status") in ("ok", "ok_dry_run", "skipped")
    if args.sentiment:
        sent = collect_sentiment(bucket=args.bucket, run_date=args.date, dry_run=args.dry_run)
        logger.info("[metron_market_data] sentiment done: %s", sent)
        ok = ok and sent.get("status") in ("ok", "ok_dry_run", "skipped")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
