"""Test fixtures + sys.path setup.

Pins ``ALPHA_ENGINE_SECRETS_SOURCE=env`` for every test so
``nousergon_lib.secrets.get_secret()`` reads from monkeypatched
env vars only — never the real SSM Parameter Store. Without this,
tests that simulate "missing API key" via ``monkeypatch.delenv``
would be silently no-op'd by a live SSM read. See
``alpha-engine-docs/private/env-to-ssm-260512.md`` § Risks.
"""

import os
import sys
from datetime import datetime, timezone

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# Hard-disable flow-doctor for the whole pytest session. The lib's
# PYTEST_CURRENT_TEST guard does not cover handler attachment at module
# IMPORT time (several tests import weekly_collector, whose module-top
# setup_logging runs during collection, before PYTEST_CURRENT_TEST is
# set) — on 2026-06-11 a local test run leaked REAL alert emails + GitHub
# issues + S3 changelog entries for synthetic fixture tickers (T0/T1/BAD).
# Must be set before any test module import, hence module level here, not
# a fixture.
os.environ.setdefault("FLOW_DOCTOR_DISABLED", "1")


class _FakeStampedMetaLib:
    """A schema-meta library stamped at the current expected version — so the
    daily_append producer's pre-append schema assert (config-I3241) passes as a
    no-op in unit tests without touching S3. Real assert BEHAVIOUR is exercised
    against a live LMDB library in tests/test_schema_migration_framework.py."""

    def __init__(self, version: int):
        self._v = version

    def has_symbol(self, name):  # noqa: D401 - fake
        return True

    def read(self, name):
        class _Item:
            pass

        item = _Item()
        item.metadata = {"schema_version": self._v}
        item.data = None
        return item


@pytest.fixture(autouse=True)
def _isolate_schema_meta_from_s3(monkeypatch):
    """Prevent daily_append's schema-version pre-append assert (config-I3241)
    from opening the real ``universe_schema_meta`` ArcticDB library over S3 in
    unit tests. Patches the single open-seam
    (``builders.daily_append.get_schema_meta_lib``) to a fake stamped at the
    live EXPECTED_SCHEMA_VERSION, so the assert is a benign no-op here and stays
    green as the migration chain grows. Same isolation philosophy as
    ``_isolate_secrets_from_ssm`` / the flow-doctor hard-disable above — a unit
    test must never reach real S3. Tests that WANT to exercise the assert use a
    real LMDB meta lib directly (test_schema_migration_framework.py)."""
    try:
        import builders.daily_append as _da
        from migrations import EXPECTED_SCHEMA_VERSION
    except Exception:
        # daily_append / migrations not importable in this environment — nothing
        # to isolate; let the test proceed.
        yield
        return
    monkeypatch.setattr(
        _da,
        "get_schema_meta_lib",
        lambda *a, **k: _FakeStampedMetaLib(EXPECTED_SCHEMA_VERSION),
        raising=False,
    )
    yield


@pytest.fixture(autouse=True)
def _isolate_entrant_seed_from_s3(monkeypatch):
    """Keep ``weekly_collector._run_daily_arctic_append``'s index-entrant seed
    (alpha-engine-config-I11444) from opening the real ArcticDB universe over S3
    in every test that drives the EOD append. Stubbed to "no entrants" — the
    step's own behaviour is exercised in test_index_entrant_seed.py, which holds
    a reference to the real function taken at import time. Only patched when
    ``weekly_collector`` is already imported, so this fixture never pulls that
    module into tests that do not use it."""
    import sys

    wc = sys.modules.get("weekly_collector")
    if wc is not None and hasattr(wc, "_seed_index_entrants"):
        monkeypatch.setattr(
            wc,
            "_seed_index_entrants",
            lambda *a, **k: {"status": "ok", "entrants": [], "seeded": [], "errors": []},
        )
    yield


@pytest.fixture(autouse=True)
def _isolate_previous_constituents_from_s3(monkeypatch):
    """Keep ``constituents.collect()`` and the constituents preflight from
    reading the real previous snapshot over S3 (alpha-engine-config-I11785).
    Stubbed to "no previous snapshot", which is the fail-closed pre-I11785
    behaviour. Tests that exercise withholding pass a snapshot explicitly or
    patch the loader; test_constituents_withhold_new_members.py holds a
    reference to the real function taken at import time. Only patched when
    the module is already imported."""
    import sys

    cons = sys.modules.get("collectors.constituents")
    if cons is not None and hasattr(cons, "_load_previous_snapshot"):
        monkeypatch.setattr(cons, "_load_previous_snapshot", lambda *a, **k: None)
    yield


@pytest.fixture(autouse=True)
def _isolate_provisional_confirmer_from_polygon(monkeypatch):
    """Keep D02's provisional spin-off confirmation (alpha-engine-config-I11812)
    from calling the live Polygon API in any test that drives
    ``historical_constituents.collect()`` with one unexplained addition. The
    stub raises, which is the fail-closed answer: the addition is refused and
    the run degrades exactly as it did before fix D. Tests of the confirmation
    itself pass ``confirm=`` or patch the seam explicitly. Only patched when the
    module is already imported."""
    import sys

    hc = sys.modules.get("collectors.historical_constituents")
    if hc is not None and hasattr(hc, "_polygon_ticker_details"):
        def _isolated(ticker):
            raise RuntimeError("Polygon is not reachable from unit tests")

        monkeypatch.setattr(hc, "_polygon_ticker_details", _isolated)
    yield


@pytest.fixture(autouse=True)
def _isolate_secrets_from_ssm(monkeypatch):
    """Force every test to read secrets from env only, not SSM.

    Also clears the per-process secret cache before each test so a prior
    test's reads don't leak into the next test's state.
    """
    monkeypatch.setenv("ALPHA_ENGINE_SECRETS_SOURCE", "env")
    try:
        from nousergon_lib.secrets import clear_cache
    except ImportError:
        # Lib not installed (rare — tests that don't import secrets path).
        yield
        return
    clear_cache()
    yield
    clear_cache()


@pytest.fixture(autouse=True)
def _placeholder_aws_account(monkeypatch):
    """Every account-bearing ARN a test builds uses the placeholder account.

    The resolvers (``infrastructure.aws_account.account_id`` and
    ``sf_preflight._account``) read ``ACCOUNT_ID`` first and fall back to sts,
    which in CI has no credentials and on a laptop answers with the real
    account. Their caches are cleared on both sides so no answer outlives a test.
    """
    monkeypatch.setenv("ACCOUNT_ID", "123456789012")

    def _clear() -> None:
        from infrastructure.aws_account import account_id

        account_id.cache_clear()
        sf_preflight = sys.modules.get("sf_preflight")
        if sf_preflight is not None:
            sf_preflight._account.cache_clear()

    _clear()
    yield
    _clear()


@pytest.fixture(autouse=True)
def _botocore_dispatch_is_restored():
    """Fail the test that leaves ``BaseClient._make_api_call`` replaced.

    Several suites (and ``shadow/interceptor.py`` itself) patch that one
    method by hand. A patch that is not restored is process-global: under
    ``--dist loadfile`` every later file on the same xdist worker inherits it,
    and the failure surfaces in whichever unrelated file happens to be
    scheduled next — tests/test_features_settled_regrade.py's 21 setup errors
    (KeyError 'VersionId', because the leaked stub answered every S3 call with
    ``{}``) came from tests/test_shadow_parity.py. Checking here names the
    test that leaked and puts the real method back so the rest of the worker
    is not poisoned.
    """
    import botocore.client

    real = botocore.client.BaseClient._make_api_call
    yield
    leaked = botocore.client.BaseClient._make_api_call
    if leaked is not real:
        botocore.client.BaseClient._make_api_call = real
        pytest.fail(
            f"botocore.client.BaseClient._make_api_call was left replaced by {leaked!r}; "
            "restore it (and shadow.interceptor._ORIGINAL) before the test ends",
            pytrace=False,
        )


@pytest.fixture(autouse=True)
def _no_live_corporate_action_scan(request, monkeypatch):
    """MorningEnrich's corporate-action scan queries Polygon and writes S3.

    Tests of the enrich path must never reach either. The scan's own tests
    (tests/test_corporate_actions_scan_manifest.py) opt out with the
    ``live_ca_scan_hook`` marker and inject fakes instead.
    """
    if request.node.get_closest_marker("live_ca_scan_hook"):
        yield
        return
    try:
        import corporate_actions.scan_manifest as _sm
    except ModuleNotFoundError:
        # A lean job (the weekly fault-injection guard installs only pytest
        # and boto3) cannot import corporate_actions, so nothing in it can
        # reach the scan either. Nothing to stub.
        yield
        return

    monkeypatch.setattr(
        _sm, "morning_scan",
        lambda *a, **k: {"status": "skipped_in_tests", "per_day": {}},
    )
    yield


def recent_trading_day_str() -> str:
    """Most recent NYSE trading day as of now, ISO ``YYYY-MM-DD``.

    Shared chokepoint for date-driven ``daily_append`` tests. ``daily_append``
    enforces an NYSE-trading-day gate (config#1572: "refusing to append a
    phantom session") — a raw ``datetime.now()`` fed straight into
    ``date_str`` detonates every weekend and market holiday (surfaced
    2026-07-03, the observed Independence Day holiday: 7 tests red on
    ``main`` with "is not an NYSE trading day"). Anchoring to the most
    recent *trading* day keeps the date a valid session (passes the gate)
    AND within the freshness threshold (staleness is 0 trading days — the
    last row IS this date), so it neither rots (the 2026-05-04
    hardcoded-date failure) nor trips the phantom-session guard.

    Originally a test-local helper in
    ``tests/test_daily_append_skip_if_exists.py`` (PR #599); promoted here
    so any new date-driven ``daily_append`` test has a single discoverable
    chokepoint instead of hand-rolling ``datetime.now()`` again (config#1630).

    Do NOT use this for the intentionally hardcoded scenario tests
    (``test_daily_append_writer_lock.py``, ``test_daily_append_macro_monotonic.py``,
    ``test_daily_append_missing_from_closes.py``,
    ``test_daily_append_trading_day_gate.py``) — those pin specific
    historical/holiday dates on purpose to exercise fixed scenarios, and
    migrating them to a live anchor would destroy what they assert.
    """
    from nousergon_lib.trading_calendar import is_trading_day, previous_trading_day

    d = datetime.now(timezone.utc).date()
    if not is_trading_day(d):
        d = previous_trading_day(d)
    return d.isoformat()


@pytest.fixture
def recent_trading_day() -> str:
    """Pytest fixture wrapping :func:`recent_trading_day_str`.

    Returns the most recent NYSE trading day as an ISO ``YYYY-MM-DD``
    string — a valid ``daily_append(date_str=...)`` anchor on any day the
    suite runs (weekday, weekend, or market holiday). Prefer this fixture
    for new tests; call the module-level function directly only when a
    fixture isn't ergonomic (e.g. inside a helper that isn't itself a
    test function).
    """
    return recent_trading_day_str()


def stub_empty_reference_maps(mock_s3) -> None:
    """Make a bare ``MagicMock()`` S3 client answer ``GetObject`` for
    ``data/sector_map.json`` / ``data/sub_sector_etf_map.json`` with a
    valid, empty JSON body, delegating every other key to the mock's
    default auto-generated response.

    `alpha-engine-config-I10923`: ``features.compute._load_sector_map`` /
    ``_load_sub_sector_etf_map`` used to swallow ANY read failure
    (including a bare ``MagicMock()``'s un-JSON-decodable default
    ``Body.read()``) into an empty map — which is exactly the silent
    degrade that issue fixes. They now raise
    ``ReferenceMapUnavailable`` instead, which is correct, but it means a
    `daily_append`/`compute_and_write` test whose S3 double doesn't care
    about these two keys needs an explicit, valid (if empty) answer for
    them rather than free-riding on the swallow. Call this right after
    constructing the mock client; it does not affect any other key the
    test DOES stub, since ``get_object.side_effect`` is only consulted
    when no more specific stub already applies to the call.
    """
    import json as _json
    from io import BytesIO
    from unittest.mock import MagicMock

    _stubbed_keys = {"data/sector_map.json", "data/sub_sector_etf_map.json"}
    _real_side_effect = mock_s3.get_object.side_effect
    _real_return_value = mock_s3.get_object.return_value

    def _side_effect(*args, **kwargs):
        key = kwargs.get("Key")
        if key in _stubbed_keys:
            body = MagicMock()
            body.read.return_value = _json.dumps({}).encode("utf-8")
            return {"Body": body}
        if _real_side_effect is not None:
            return _real_side_effect(*args, **kwargs)
        return _real_return_value

    mock_s3.get_object.side_effect = _side_effect
