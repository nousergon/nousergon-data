"""The companies the document corpus and the daily news fetch for: one resolver.

The list is what the system is deciding on, never the whole universe: filling for all
~900 names cost about three hours of vendor calls per weekly run and stopped the run
of 2026-07-29. It has two parts:

* **the feed**: the names Crucible's universe champion chose, which Crucible writes
  after every trading session to ``universe/{trading_day}/members.json``;
* **the held names**, from Metron's holdings artifact. A position needs evidence
  whether or not it ranks this week.

The feed used to be ``universe_membership/latest.json``. Its writer stopped on
2026-10-24 and nothing here noticed: for two months the loads ran on that day's ranking
and reported full coverage. So a feed older than ``MAX_FEED_AGE_DAYS`` is refused.

FAIL LOUD. A missing, empty or old feed raises. There is deliberately no fallback to a
wider list: that would be invisible until the next timeout or vendor bill.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Protocol, TypedDict, cast

logger = logging.getLogger(__name__)

# An equity ticker every downstream vendor can actually resolve: 1-5 letters,
# optionally a share-class suffix (BRK.B, BF-B). Deliberately strict.
#
# Why this exists: the held-position artifact is Metron's, and Metron holds
# more than equities. Measured 2026-07-30, the live held set contained
# ``912828YK0`` — a US Treasury CUSIP. Every ingestion source in this package
# is equity-only (EDGAR by CIK, Polygon news), so a CUSIP is
# a guaranteed wasted request PER SOURCE, PER RUN, forever, and lands in the
# corpus as a permanent gap that no watermark can ever close.
_TICKER_RE = re.compile(r"^[A-Z]{1,5}([.-][A-Z]{1,2})?$")

DEFAULT_BUCKET = "alpha-engine-research"

# Crucible's store. Its keys carry the trading day and there is no pointer, so the newest
# is found by listing from the oldest day still accepted: at most a dozen keys, never a
# page of a growing prefix.
CRUCIBLE_BUCKET = "alpha-engine-crucible-v2"
FEED_PREFIX = "crucible/universe/"
_FEED_KEY_RE = re.compile(r"^crucible/universe/(\d{4}-\d{2}-\d{2})/members\.json$")

# Written every trading evening, so the longest normal gap is a holiday weekend (4 days).
# Ten leaves room for one missed week-start and still catches a writer that stopped.
MAX_FEED_AGE_DAYS = 10

# Metron's held-position artifact — the same key collectors/daily_news.py
# already reads, so the daily and weekly paths resolve one identical set
# (rag-corpus-policy.md §2.3, one fetch one corpus).
HOLDINGS_UNIVERSE_KEY = "metron/holdings_universe.json"


class _Listed(TypedDict):
    Key: str
    LastModified: datetime


class _Listing(TypedDict, total=False):
    Contents: list[_Listed]


class _Lists(Protocol):
    def list_objects_v2(self, *, Bucket: str, Prefix: str, StartAfter: str) -> _Listing: ...  # noqa: N803 -- S3's names


class RagScope(TypedDict):
    tickers: list[str]
    counts: dict[str, int]
    run_date: str
    generated_at: str
    source: str


class RagScopeUnavailable(RuntimeError):
    """The feed is missing, empty or too old.

    Raised rather than degraded-to-wider: a corpus that quietly fills for the
    whole board is exactly the 903-ticker regression config-I5700 removed, and
    it surfaces only as a vendor bill or a timeout hours later.
    """


def _get_json(s3_client: Any, bucket: str, key: str) -> dict | None:
    """Return a parsed S3 JSON object, or None when absent/unparseable.

    Callers decide the fail-loud policy — this helper deliberately does not,
    because the two artifacts it serves have different criticality.
    """
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
    except Exception as e:
        logger.warning("[rag_scope] could not read s3://%s/%s: %s", bucket, key, e)
        return None
    try:
        return json.loads(obj["Body"].read())
    except Exception as e:
        logger.warning("[rag_scope] unparseable JSON at s3://%s/%s: %s", bucket, key, e)
        return None


# A yfinance exchange suffix on a held listing: ``NOVN.SW``, ``RMS.PA``,
# ``SU.PA``, ``1299.HK``. Metron's symbology (``to_yf_symbol``) only ever emits
# a one- or two-letter suffix, and only for a NON-US listing — a US share class
# is spelled with a dash there (``BRK-B``). ``ATAI.CVR`` is not a listing
# suffix and does not match.
_FOREIGN_LISTING_RE = re.compile(r"^(?P<base>[A-Z0-9]+)\.(?P<suffix>[A-Z]{1,2})$")


def foreign_only_held_tickers(holdings_payload: dict) -> list[str]:
    """Held broker symbols whose ONLY held listing is on a non-US exchange.

    Metron's ``holdings_universe.json`` publishes two views of one held set:
    ``holdings[].yf_symbol`` (foreign listings exchange-suffixed, ``SU.PA``)
    and ``tickers`` (the BARE broker symbol, ``SU``). Every source this package
    ingests from is US-only — EDGAR by CIK, Polygon news by US ticker — so a
    bare foreign symbol either resolves to nothing or, worse, to a DIFFERENT
    US issuer that happens to share it. Measured on the 2026-09-25 weekly
    rehearsal: a held Schneider Electric (``SU.PA``) put ``SU`` in the scope and
    the corpus filed Suncor Energy's 40-Fs, 8-Ks and Form 4s as its evidence;
    Novartis (``NOVN.SW``) and Hermès (``RMS.PA``) went to EDGAR as ``NOVN`` /
    ``RMS``. Metron's own symbology module states the hazard: "a bare ``1299``
    either fails to resolve or silently matches the wrong US line."

    A symbol is foreign-only when it is NOT itself a held ``yf_symbol`` (a
    held US line of the same name keeps it) and some held ``yf_symbol`` is that
    symbol plus an exchange suffix. The payload carries no broker→yf join key,
    so the base-plus-suffix match is the join; it is exact, never a prefix.
    """
    held_yf = {
        str(h.get("yf_symbol") or "").strip().upper()
        for h in (holdings_payload.get("holdings") or [])
        if isinstance(h, dict)
    }
    foreign_bases = {
        m.group("base") for m in map(_FOREIGN_LISTING_RE.match, held_yf) if m
    }
    tickers = {
        str(t).strip().upper() for t in (holdings_payload.get("tickers") or []) if t
    }
    return sorted(t for t in tickers if t in foreign_bases and t not in held_yf)


def _load_holdings(s3_client: Any, bucket: str) -> tuple[list[str], list[str]]:
    """Held tickers from Metron's holdings artifact, and the foreign-only ones dropped.

    NON-FATAL on absence, matching collectors/daily_news.py's posture: a
    missing Metron artifact narrows coverage (held names lose fresh evidence)
    but cannot corrupt it, and blocking the entire corpus fill on a
    cross-product artifact is the worse failure. The degradation is logged at
    WARNING naming exactly what is not covered, never swallowed silently.

    Foreign-only listings (:func:`foreign_only_held_tickers`) are dropped here,
    BEFORE the union with the feed, and named in the log: the bare symbol
    names a different company to every US source. Dropping them from the held
    slice only means a symbol the feed carries (where ``SU`` IS
    Suncor) is still covered.
    """
    data = _get_json(s3_client, bucket, HOLDINGS_UNIVERSE_KEY)
    if not data:
        logger.warning(
            "[rag_scope] holdings artifact s3://%s/%s unavailable — HELD NAMES "
            "WILL NOT BE COVERED this run (feed only). Not fatal, but "
            "positions go without fresh evidence until it returns.",
            bucket, HOLDINGS_UNIVERSE_KEY,
        )
        return [], []
    tickers = [str(t).strip().upper() for t in (data.get("tickers") or []) if t]
    foreign = set(foreign_only_held_tickers(data))
    if foreign:
        logger.warning(
            "[rag_scope] dropped %d held foreign-listing symbol(s) %s — held only "
            "on a non-US exchange, and every ingestion source here is US-only, so "
            "the bare symbol would resolve to nothing or to a different US issuer. "
            "These positions carry NO corpus evidence",
            len(foreign), sorted(foreign),
        )
        tickers = [t for t in tickers if t not in foreign]
    logger.info("[rag_scope] holdings: %d held ticker(s) (as_of=%s)",
                len(tickers), data.get("as_of"))
    return tickers, sorted(foreign)


def _load_feed(s3_client: _Lists, today: date) -> tuple[str, list[str], str]:
    """``(trading_day, tickers, generated_at)`` of the newest feed, or raise."""
    oldest = today - timedelta(days=MAX_FEED_AGE_DAYS)
    where = f"s3://{CRUCIBLE_BUCKET}/{FEED_PREFIX}"
    listed = s3_client.list_objects_v2(
        Bucket=CRUCIBLE_BUCKET, Prefix=f"{FEED_PREFIX}2", StartAfter=f"{FEED_PREFIX}{oldest}",
    )
    feeds = {
        m.group(1): obj
        for obj in listed.get("Contents", [])
        if (m := _FEED_KEY_RE.match(obj["Key"]))
    }
    if not feeds:
        raise RagScopeUnavailable(
            f"no feed under {where} since {oldest}: Crucible writes one every trading "
            f"evening, so its daily run has stopped. Refusing to load for an older list."
        )
    trading_day = max(feeds)
    newest = feeds[trading_day]
    feed = cast("dict[str, list[str]]", _get_json(s3_client, CRUCIBLE_BUCKET, newest["Key"]) or {})
    tickers = [t.strip().upper() for t in feed.get("members") or [] if t.strip()]
    if not tickers:
        raise RagScopeUnavailable(
            f"{newest['Key']} is unreadable or names no members. Refusing to widen."
        )
    return trading_day, tickers, newest["LastModified"].isoformat()


def load_rag_scope(
    *,
    bucket: str = DEFAULT_BUCKET,
    s3_client: Any = None,
    today: date | None = None,
) -> RagScope:
    """Resolve the fetch set. Returns ``{tickers, counts, run_date, generated_at, source}``.

    ``bucket`` holds the holdings artifact. Raises :class:`RagScopeUnavailable` when the
    feed is missing, empty or older than ``MAX_FEED_AGE_DAYS``; never widens.
    """
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")

    feed_day, feed_tickers, generated_at = _load_feed(
        cast("_Lists", s3_client), today or datetime.now(timezone.utc).date()
    )

    held, foreign_held = _load_holdings(s3_client, bucket)
    candidates = sorted(set(feed_tickers) | set(held))

    # Drop anything no equity source can resolve (see _TICKER_RE). Named in the
    # log rather than silently dropped — a non-equity holding is a real
    # position that will carry no corpus evidence, which a reader of the
    # coverage numbers has to be able to account for.
    tickers = [t for t in candidates if _TICKER_RE.match(t)]
    rejected = [t for t in candidates if not _TICKER_RE.match(t)]
    if rejected:
        logger.warning(
            "[rag_scope] dropped %d non-equity identifier(s) no ingestion "
            "source can resolve: %s — these carry NO corpus evidence",
            len(rejected), rejected,
        )

    source = f"s3://{CRUCIBLE_BUCKET}/{FEED_PREFIX}{feed_day}/members.json"
    logger.info(
        "[rag_scope] resolved %d ticker(s): feed of %s %d ∪ held %d (source: %s)",
        len(tickers), feed_day, len(set(feed_tickers)), len(set(held)), source,
    )
    return {
        "tickers": tickers,
        "counts": {
            "total": len(tickers),
            "feed": len(set(feed_tickers)),
            "held": len(set(held)),
            "rejected_non_equity": len(rejected),
            "rejected_foreign_listing": len(foreign_held),
        },
        "run_date": feed_day,
        # When the feed was written. A freshness check that grades the corpus against this
        # scope needs it to tell "the ingest stopped" apart from "the scope changed after
        # the last ingest ran" (alpha-engine-config-I12468).
        "generated_at": generated_at,
        "source": source,
    }


def load_rag_scope_tickers(
    *,
    bucket: str = DEFAULT_BUCKET,
    s3_client: Any = None,
) -> list[str]:
    """Ticker-list convenience wrapper over :func:`load_rag_scope`."""
    return load_rag_scope(bucket=bucket, s3_client=s3_client)["tickers"]
