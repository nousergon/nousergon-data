"""Unit tests for the synchronous CI-failure -> ci-watch-spot dispatcher.

Hermetic: ``nousergon_lib.ec2_spot`` and ``boto3`` are stubbed in sys.modules
BEFORE importing index (mirrors scheduled-groom-dispatcher/test_handler.py).
Validates: a valid event launches a spot box and fires an async SSM command;
the on-demand fallback on spot capacity exhaustion; a total launch failure
(spot AND on-demand exhausted) returns a clean launched:false rather than
raising; the (repo, sha)-scoped concurrency lock (narrower than groom's
per-tier lock — two different shas on the same repo must NOT block each
other); a post-launch SSM-send failure terminates the box and returns
launched:false; a malformed event returns launched:false rather than raising;
the kill-switch short-circuit; and the config#2267 launch-path hardening — a
failed concurrency probe launches WITH dedupe_degraded:true recorded
(site 1), and the load-bearing discriminator tags ride the RunInstances
launch call ATOMICALLY via extra_tags (site 2 root fix, config#2292) — the
PR758 post-launch create_tags bounded-retry/terminate path is gone entirely.
"""

from __future__ import annotations

import json
import os
import sys
import types
from urllib.parse import urlparse

import pytest

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


# ── Stub nousergon_lib.ec2_spot + boto3 before importing index ─────────────────
class _SpotLaunchError(Exception):
    pass


class _SpotCapacityExhausted(_SpotLaunchError):
    pass


class _SpotQuotaExceededError(_SpotLaunchError):
    """config#2698 — account-wide spot quota (e.g. MaxSpotInstanceCountExceeded),
    distinct from ordinary per-pool capacity exhaustion."""


def _install_stubs(launch_impl, boto_clients):
    ec2_spot_mod = types.ModuleType("nousergon_lib.ec2_spot")
    ec2_spot_mod.SpotLaunchError = _SpotLaunchError
    ec2_spot_mod.SpotCapacityExhausted = _SpotCapacityExhausted
    ec2_spot_mod.SpotQuotaExceededError = _SpotQuotaExceededError
    ec2_spot_mod.launch = launch_impl
    sys.modules["nousergon_lib.ec2_spot"] = ec2_spot_mod
    # nousergon-lib >= v0.124.344's spot_dispatch imports krepis.ec2_spot itself
    # (not the nousergon_lib.ec2_spot shim), so the stub stands in under that
    # name too: in sys.modules and as the krepis package attribute, which
    # `import krepis.ec2_spot as _ec2_spot` reads first.
    sys.modules["krepis.ec2_spot"] = ec2_spot_mod
    import krepis  # noqa: PLC0415

    krepis.ec2_spot = ec2_spot_mod

    boto3_mod = types.ModuleType("boto3")
    boto3_mod.client = lambda name, **kw: boto_clients[name]
    sys.modules["boto3"] = boto3_mod


class _FakeS3Body:
    def __init__(self, data: bytes):
        self._data = data

    def read(self) -> bytes:
        return self._data


class _FakeS3:
    """Fake S3 client for the config#2862 signature-repeat probe.

    ``objects`` maps a full S3 key to its raw JSON bytes content (signature
    markers, mirroring scheduled-groom-dispatcher/test_handler.py's _FakeS3
    shape for consistency across the fleet's dispatcher test suites).
    """

    def __init__(self, objects: dict | None = None):
        self._objects = objects or {}
        self.puts: list[dict] = []

    def list_objects_v2(self, Bucket, Prefix):  # noqa: N803 — boto3 kwarg names
        keys = [k for k in self._objects if k.startswith(Prefix)]
        return {"Contents": [{"Key": k} for k in keys]}

    def get_object(self, Bucket, Key):  # noqa: N803 — boto3 kwarg names
        return {"Body": _FakeS3Body(self._objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType=None):  # noqa: N803 — boto3 kwarg names
        self.puts.append({"Bucket": Bucket, "Key": Key, "Body": Body, "ContentType": ContentType})
        return {}


class _FakeWaiter:
    def wait(self, **kw):
        return None


class _FakeEc2:
    def __init__(self, running_instances=None):
        self.terminated = []
        # {(repo, sha) -> [instance_ids]} already "live" for the concurrency
        # guard's describe_instances check to find.
        self._running_instances = dict(running_instances or {})

    def get_waiter(self, name):
        return _FakeWaiter()

    def terminate_instances(self, InstanceIds):  # noqa: N803 — boto3 kwarg name
        self.terminated.extend(InstanceIds)
        return {"TerminatingInstances": [{"InstanceId": i} for i in InstanceIds]}

    def describe_instances(self, Filters):  # noqa: N803 — boto3 kwarg name
        by_name = {f["Name"]: f["Values"] for f in Filters}
        repo = by_name.get("tag:ci-watch-repo", [None])[0]
        sha = by_name.get("tag:ci-watch-sha", [None])[0]
        ids = self._running_instances.get((repo, sha), [])
        return {"Reservations": [{"Instances": [{"InstanceId": i} for i in ids]}]} if ids else {"Reservations": []}


class _FakeSsm:
    def __init__(self):
        self.sent = []

    def describe_instance_information(self, **kw):
        return {"InstanceInformationList": [{"PingStatus": "Online"}]}

    def send_command(self, **kw):
        self.sent.append(kw)
        return {"Command": {"CommandId": "cmd-123"}}


def _load(monkeypatch, *, launch_impl=None, env=None, running_instances=None,
         s3_objects=None):
    for k, v in (env or {}).items():
        monkeypatch.setenv(k, v)
    ssm = _FakeSsm()
    ec2 = _FakeEc2(running_instances=running_instances)
    s3 = _FakeS3(s3_objects)
    clients = {"ec2": ec2, "ssm": ssm, "s3": s3}
    if launch_impl is None:
        launch_impl = lambda types_, subnets, **kw: "i-stub"  # noqa: E731
    _install_stubs(launch_impl, clients)
    # Derive the stub requirement from index.py's live import graph and fail
    # loud on drift here, rather than as a ModuleNotFoundError at deploy time
    # (config#1746 pattern — see scheduled-groom-dispatcher/test_handler.py).
    from _shared.hermetic_import_guard import assert_hermetic_imports_satisfied

    assert_hermetic_imports_satisfied(__file__)
    import importlib

    # nousergon_lib.spot_dispatch (config#2106) sits between index.py and the
    # stubbed nousergon_lib.ec2_spot/boto3 above. Its own `from nousergon_lib
    # import ec2_spot` / `import boto3` bindings are resolved once at ITS
    # import time — if it's already cached in sys.modules from a prior test's
    # stub, `import index` + reload(index) alone would NOT re-resolve those
    # bindings (index just re-fetches the same, stale spot_dispatch module
    # object). Reload spot_dispatch in place first (never a bare del+reimport
    # — see reference_pytest_del_reimport_vs_reload_fixture_corruption_260709)
    # so every test sees the CURRENT stub.
    if "nousergon_lib.spot_dispatch" in sys.modules:
        importlib.reload(sys.modules["nousergon_lib.spot_dispatch"])
    else:
        import nousergon_lib.spot_dispatch  # noqa: F401 — first import picks up the current stub

    # SpotProbeError back-fill (config#2267 site 1): index.py imports it and
    # its requirements pin nousergon-lib v0.106.0 (the first version carrying
    # it), but a local/shared environment may still have an OLDER installed
    # lib. Inject a name-compatible stand-in so the suite runs under both —
    # under >= 0.106.0 the real class is present and this is a no-op. (Reload
    # above re-executes the module, so re-check every _load call.)
    _sd = sys.modules["nousergon_lib.spot_dispatch"]
    if not hasattr(_sd, "SpotProbeError"):
        _sd.SpotProbeError = type("SpotProbeError", (Exception,), {})

    import index

    importlib.reload(index)
    index._test_ssm = ssm  # expose for assertions
    index._test_ec2 = ec2
    index._test_s3 = s3
    return index


def _event(**overrides):
    base = {
        "repo": "nousergon/alpha-engine-config",
        "sha": "abc1234def5678900000000000000000000abcd",
        "run_id": "123456789",
        "run_url": "https://github.com/nousergon/alpha-engine-config/actions/runs/123456789",
        "workflow": "Fleet CI",
        "branch": "main",
    }
    base.update(overrides)
    return base


def test_valid_event_launches_spot_and_sends_async_ssm(monkeypatch):
    calls = {}

    def _launch(types_, subnets, **kw):
        calls["spot"] = kw.get("spot")
        calls["profile"] = kw.get("iam_instance_profile")
        calls["tag_name"] = kw.get("tag_name")
        calls["extra_tags"] = kw.get("extra_tags")
        return "i-abc"

    idx = _load(monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(), None)
    assert out["launched"] is True
    assert out["reason"] == "launched"
    assert out["instance_id"] == "i-abc"
    assert out["market"] == "spot"
    assert out["command_id"] == "cmd-123"
    assert out["repo"] == "nousergon/alpha-engine-config"
    assert calls["spot"] is True
    assert calls["profile"] == "alpha-engine-ci-watch-executor-profile"
    assert calls["tag_name"] == "alpha-engine-ci-watch-spot"
    # config#2292 root fix: the repo+sha discriminator tags ride the SAME
    # RunInstances call as the launch itself (extra_tags), not a separate
    # post-launch create_tags call.
    # I5751/I5727: launch_with_fallback tags every launch with
    # LaunchMarket/LaunchReason, so assert the caller's own tags by key
    # rather than exact-dict equality — the contract is "these tags ride
    # RunInstances", never "nothing else may".
    assert calls["extra_tags"]["ci-watch-repo"] == "nousergon/alpha-engine-config"
    assert calls["extra_tags"]["ci-watch-sha"] == "abc1234def5678900000000000000000000abcd"
    assert calls["extra_tags"]["LaunchMarket"] == "spot"
    assert calls["extra_tags"]["LaunchReason"] == "spot_ok"
    assert idx._test_ec2.terminated == []
    sent = idx._test_ssm.sent[0]
    cmd = sent["Parameters"]["commands"][0]
    # Cut over to the unified artifact (EPIC config-I4992 step 3): the CI
    # fields cross as ENV, because that is what the unified bootstrap reads.
    # Passed as flags they would every one arrive unset and the agent would
    # diagnose nothing, silently.
    assert "exec bash infrastructure/overseer_spot_bootstrap.sh --playbook ci-watch" in cmd
    # The legacy per-lane bootstrap was deleted by alpha-engine-config-I7987;
    # this stays as an absence guard so a revert to it is loud, not silent.
    assert "ci_watch_spot_bootstrap.sh" not in cmd
    assert 'export CI_REPO="nousergon/alpha-engine-config"' in cmd
    assert 'export CI_SHA="abc1234def5678900000000000000000000abcd"' in cmd
    assert 'export CI_RUN_URL="https://github.com' in cmd
    assert "--ci-repo" not in cmd and "--ci-sha" not in cmd
    assert "export HOME=/root" in cmd
    # run_token is NOT threaded into the box (no in-box consumer — the
    # completion marker keys directly on repo+sha) — only a Lambda-side
    # correlation id, surfaced via the SSM Comment field instead.
    assert "run_token" not in cmd
    assert "CI_WATCH_RUN_TOKEN" not in cmd
    assert "token" in sent["Comment"]

    assert sent["Parameters"]["executionTimeout"] == [str(idx.MAX_RUNTIME_SECONDS)]


def test_dispatch_record_written_for_ci_watch_liveness_probe(monkeypatch):
    """config#3173: right after a successful launch, the full dispatch fields
    land at ci_watch/_control/dispatched/{repo}-{sha}.json — the sibling
    ci-watch-liveness-probe Lambda's ONLY way to reconstruct a relaunch if
    this box is reclaimed mid-run (it has no watch-log to read from, unlike
    Fleet-SF Watch)."""
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(), None)
    assert out["launched"] is True

    puts = idx._test_s3.puts
    assert len(puts) == 1
    assert puts[0]["Key"] == (
        "ci_watch/_control/dispatched/nousergon-alpha-engine-config-"
        "abc1234def5678900000000000000000000abcd.json"
    )
    record = json.loads(puts[0]["Body"])
    assert record["repo"] == "nousergon/alpha-engine-config"
    assert record["sha"] == "abc1234def5678900000000000000000000abcd"
    assert record["run_id"]
    parsed_run_url = urlparse(record["run_url"])
    assert parsed_run_url.scheme == "https"
    assert parsed_run_url.netloc == "github.com"
    assert record["workflow"]
    assert record["branch"]
    assert record["instance_id"] == out["instance_id"]


def test_dispatch_record_skipped_for_drill(monkeypatch):
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(is_drill="true"), None)
    assert out["launched"] is True
    assert idx._test_s3.puts == []


def test_dispatch_record_write_failure_does_not_block_launch(monkeypatch):
    """Best-effort: a broken S3 write must never fail the primary dispatch —
    it only degrades the reclaim checker to its own escalation path later."""
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})

    def _boom(Bucket, Key, Body, ContentType=None):  # noqa: N803
        raise RuntimeError("S3 outage")

    idx._test_s3.put_object = _boom
    out = idx.handler(_event(), None)
    assert out["launched"] is True


def test_on_demand_fallback_on_spot_capacity_exhaustion(monkeypatch):
    seen = []

    def _launch(types_, subnets, **kw):
        seen.append(kw.get("spot"))
        if kw.get("spot"):
            raise _SpotCapacityExhausted("no capacity in any pool")
        return "i-ondemand"

    idx = _load(monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(), None)
    assert out["launched"] is True
    assert out["market"] == "on-demand"
    assert out["instance_id"] == "i-ondemand"
    assert seen == [True, False]  # tried spot, then on-demand


def test_total_launch_exhaustion_returns_clean_false_not_raise(monkeypatch):
    # SYNCHRONOUS contract (index.py docstring): unlike groom's fail-loud
    # posture, spot AND on-demand both exhausted must be a clean return, not
    # an exception — the GHA caller needs a JSON verdict to branch on.
    def _launch(types_, subnets, **kw):
        raise _SpotCapacityExhausted("exhausted everywhere")

    idx = _load(monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(), None)
    assert out["launched"] is False
    assert out["reason"] == "launch_failed"
    assert "exhausted everywhere" in out["error"]
    assert idx._test_ssm.sent == []


def test_non_capacity_launch_error_returns_clean_false(monkeypatch):
    def _launch(types_, subnets, **kw):
        raise _SpotLaunchError("RunInstances denied")

    idx = _load(monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(), None)
    assert out["launched"] is False
    assert out["reason"] == "launch_failed"


def test_concurrency_skip_when_same_repo_and_sha_already_running(monkeypatch):
    launched = []

    def _launch(types_, subnets, **kw):
        launched.append(True)
        return "i-new"

    idx = _load(
        monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"},
        running_instances={
            ("nousergon/alpha-engine-config", "abc1234def5678900000000000000000000abcd"): ["i-already-running"],
        },
    )
    out = idx.handler(_event(), None)
    assert out["launched"] is False
    assert out["reason"] == "concurrent_skip"
    assert out["existing_instance_ids"] == ["i-already-running"]
    assert launched == []  # never even attempted a spot launch — zero spend


def test_different_sha_same_repo_is_not_blocked(monkeypatch):
    # This is the whole point of the (repo, sha) granularity — a bare-repo
    # lock (like groom's per-tier lock) would wrongly starve a second commit's
    # independent CI failure on the same repo.
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
        running_instances={
            ("nousergon/alpha-engine-config", "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"): ["i-other-sha"],
        },
    )
    out = idx.handler(_event(sha="abc1234def5678900000000000000000000abcd"), None)
    assert out["launched"] is True
    assert out["instance_id"] == "i-new"


def test_different_repo_same_sha_is_not_blocked(monkeypatch):
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
        running_instances={
            ("nousergon/other-repo", "abc1234def5678900000000000000000000abcd"): ["i-other-repo"],
        },
    )
    out = idx.handler(_event(), None)
    assert out["launched"] is True


def test_concurrency_check_failure_still_launches(monkeypatch):
    # config#2267 site 1 POLICY: a broken probe must never block a launch —
    # coverage beats dedupe. (Under nousergon-lib >= 0.106.0 the raw
    # describe_instances error surfaces as SpotProbeError and the launch is
    # flagged dedupe_degraded; under the old fail-open lib it degrades to []
    # silently. Either way the box launches — the explicit degraded-flag
    # contract is pinned separately below.)
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )

    def _boom(Filters):  # noqa: N803 — boto3 kwarg name
        raise RuntimeError("EC2 API hiccup")

    idx._test_ec2.describe_instances = _boom
    out = idx.handler(_event(), None)
    assert out["launched"] is True


def test_probe_failure_launches_with_dedupe_degraded_recorded(monkeypatch):
    """config#2267 site 1: SpotProbeError from the concurrency probe →
    proceed to launch, with dedupe_degraded:true + the probe error recorded
    in the returned verdict (lib-version-agnostic via a direct monkeypatch
    of the probe primitive)."""
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-degraded",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )

    def _probe_down(*args, **kwargs):
        raise idx.SpotProbeError("concurrency probe failed for tag_name='alpha-engine-ci-watch-spot': ThrottlingException: rate exceeded")

    monkeypatch.setattr(idx.spot_dispatch, "running_instance_ids", _probe_down)
    out = idx.handler(_event(), None)
    assert out["launched"] is True
    assert out["dedupe_degraded"] is True
    # The verdict names the probe error — the GHA caller archives it.
    assert "ThrottlingException" in out["dedupe_probe_error"]
    # A healthy probe keeps the flag False.
    idx2 = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out2 = idx2.handler(_event(), None)
    assert out2["launched"] is True
    assert out2["dedupe_degraded"] is False
    assert "dedupe_probe_error" not in out2


def test_discriminator_tags_ride_the_launch_call_not_a_separate_create_tags(monkeypatch):
    """config#2292 root fix for config#2267 site 2: the (repo, sha)
    discriminator tags are passed to spot_dispatch.launch_with_fallback as
    extra_tags — merged into krepis.ec2_spot.launch's RunInstances
    TagSpecifications — so there is no separate post-launch create_tags call
    left to retry or fail. A launch that succeeds is a fully-tagged launch,
    unconditionally; no ec2.create_tags call happens at all."""
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-atomic",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )
    out = idx.handler(_event(), None)
    assert out["launched"] is True
    assert out["instance_id"] == "i-atomic"
    assert idx._test_ec2.terminated == []
    assert not hasattr(idx._test_ec2, "create_tags_attempts")


def test_post_launch_ssm_failure_terminates_instance_returns_clean_false(monkeypatch):
    idx = _load(
        monkeypatch,
        launch_impl=lambda types_, subnets, **kw: "i-orphan",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )

    def _boom_send(**kw):
        raise RuntimeError("SSM SendCommand failed")

    idx._test_ssm.send_command = _boom_send
    out = idx.handler(_event(), None)
    assert out["launched"] is False
    assert out["reason"] == "post_launch_failed"
    assert out["instance_id"] == "i-orphan"
    # The just-launched box was terminated (not orphaned), and the handler
    # still returned a clean result instead of raising.
    assert idx._test_ec2.terminated == ["i-orphan"]


def test_malformed_event_returns_clean_false_not_raise(monkeypatch):
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(sha="not-a-sha"), None)
    assert out["launched"] is False
    assert out["reason"] == "invalid_event"
    assert idx._test_ssm.sent == []


def test_missing_field_returns_clean_false(monkeypatch):
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    event = _event()
    del event["repo"]
    out = idx.handler(event, None)
    assert out["launched"] is False
    assert out["reason"] == "invalid_event"


def test_run_url_with_dollar_sign_rejected(monkeypatch):
    # Under `set -u` in the double-quoted prelude export, a `$`-bearing
    # run_url could expand as a positional param and abort the prelude
    # (same gotcha groom's own run_url note documents).
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(run_url="https://example.com/$2Fbad"), None)
    assert out["launched"] is False
    assert out["reason"] == "invalid_event"


def test_disabled_flag_short_circuits(monkeypatch):
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "false"})
    out = idx.handler(_event(), None)
    assert out["launched"] is False
    assert out["reason"] == "disabled"
    assert idx._test_ssm.sent == []


# ── config#2223: weekly synthetic canary drill ───────────────────────────────


def test_drill_synthesizes_isolated_identity_and_launches(monkeypatch):
    """The happy path the weekly canary exists to verify: `{"is_drill":
    "true"}` (the EventBridge Scheduler rule's entire static Input)
    round-trips the REAL launch pipe with a code-synthesized drill identity —
    DRILL_REPO + per-day sha — plus the sf-watch-drill discriminator tag."""
    from datetime import datetime, timezone

    calls = {}

    def _launch(types_, subnets, **kw):
        calls["extra_tags"] = kw.get("extra_tags")
        return "i-stub"

    idx = _load(monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler({"is_drill": "true"}, None)
    expected_sha = idx._drill_sha(datetime.now(timezone.utc))
    assert out["launched"] is True
    assert out["is_drill"] is True
    assert out["repo"] == idx.DRILL_REPO == "nousergon/ci-watch-drill"
    assert out["sha"] == expected_sha
    # I5751/I5727: launch_with_fallback tags every launch with
    # LaunchMarket/LaunchReason, so assert the caller's own tags by key
    # rather than exact-dict equality — the contract is "these tags ride
    # RunInstances", never "nothing else may".
    assert calls["extra_tags"]["ci-watch-repo"] == idx.DRILL_REPO
    assert calls["extra_tags"]["ci-watch-sha"] == expected_sha
    assert calls["extra_tags"]["sf-watch-drill"] == "true"
    assert calls["extra_tags"]["LaunchMarket"] == "spot"
    assert calls["extra_tags"]["LaunchReason"] == "spot_ok"
    cmd = idx._test_ssm.sent[0]["Parameters"]["commands"][0]
    assert 'export CI_IS_DRILL="true"' in cmd
    assert f'export CI_REPO="{idx.DRILL_REPO}"' in cmd
    assert f'export CI_SHA="{expected_sha}"' in cmd


def test_drill_identity_can_never_collide_with_a_real_dispatch(monkeypatch):
    """Pins the structural isolation invariant (index.DRILL_REPO comment):
    the drill sha is allowlist-valid but per-day-deterministic, DRILL_REPO is
    not a real fleet repository, and the slash-flattened completion-marker
    stem contains 'drill-' — so a drill can never dedupe-block a real
    dispatch and its marker key never collides with a real one."""
    from datetime import datetime, timezone

    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    sha = idx._drill_sha(datetime.now(timezone.utc))
    assert idx._SHA_RE.match(sha)
    # ci_watch_run.sh's completion key stem is "{repo//\//-}-{sha}" — for a
    # drill that is "nousergon-ci-watch-drill-<sha>", which contains "drill-".
    marker_stem = f"{idx.DRILL_REPO.replace('/', '-')}-{sha}"
    assert "drill-" in marker_stem
    # Deterministic within a day — a duplicate drill dedupes against itself.
    assert sha == idx._drill_sha(datetime.now(timezone.utc))


def test_drill_ignores_payload_supplied_identity(monkeypatch):
    """ISOLATION INVARIANT: even a payload that smuggles a real (repo, sha)
    into a drill gets the code-synthesized drill identity — no payload can
    point a drill at a real dispatch's lock/marker keys."""
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler({
        "is_drill": "true",
        "repo": "nousergon/alpha-engine-config",
        "sha": "abc1234def5678900000000000000000000abcd",
        "run_id": "123456789",
        "run_url": "https://github.com/nousergon/alpha-engine-config/actions/runs/123456789",
        "workflow": "Fleet CI",
        "branch": "main",
    }, None)
    assert out["launched"] is True
    assert out["repo"] == idx.DRILL_REPO
    cmd = idx._test_ssm.sent[0]["Parameters"]["commands"][0]
    assert '--ci-repo "nousergon/alpha-engine-config"' not in cmd


def test_drill_same_day_duplicate_dedupes_against_itself_only(monkeypatch):
    from datetime import datetime, timezone

    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    sha = idx._drill_sha(datetime.now(timezone.utc))
    idx2 = _load(
        monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"},
        running_instances={(idx.DRILL_REPO, sha): ["i-drill-live"]},
    )
    out = idx2.handler({"is_drill": "true"}, None)
    assert out["launched"] is False
    assert out["reason"] == "concurrent_skip"
    assert idx2._test_ssm.sent == []


def test_malformed_is_drill_returns_clean_false(monkeypatch):
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler({"is_drill": "yes-please"}, None)
    assert out["launched"] is False
    assert out["reason"] == "invalid_event"
    assert idx._test_ssm.sent == []


def test_non_drill_dispatch_carries_no_drill_tag_and_is_drill_false(monkeypatch):
    calls = {}

    def _launch(types_, subnets, **kw):
        calls["extra_tags"] = kw.get("extra_tags")
        return "i-stub"

    idx = _load(monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    out = idx.handler(_event(), None)
    assert out["launched"] is True
    assert out["is_drill"] is False
    assert "sf-watch-drill" not in calls["extra_tags"]
    cmd = idx._test_ssm.sent[0]["Parameters"]["commands"][0]
    assert 'export CI_IS_DRILL="false"' in cmd


# ── config#2862: signature-repeat launch dedup ───────────────────────────────
# A SHA-independent latent infra defect fails EVERY new commit's CI, so the
# (repo, sha) concurrency lock above can never collapse it — each of N
# post-merge commits legitimately gets a distinct sha and its own box, even
# though every box will independently diagnose the SAME root cause and no-op
# as a REPEAT. These tests pin the additional pre-launch check: consult the
# S3 signature control-plane (populated by the on-box agents themselves via
# ci_watch_claim_attempt_signature.sh) for ANY marker under
# ci_watch/_control/signatures/{repo}/{today}/ that already carries a
# fix_pr — a hit skips the launch; no markers / no fix_pr yet / any read
# failure all fail OPEN (launch proceeds), per the binding coverage-beats-
# dedup guardrail.


def _sig_key(idx, repo: str, sig_hash: str = "abc123def456") -> str:
    from datetime import datetime, timezone

    repo_flat = repo.replace("/", "-")
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return f"{idx.CI_WATCH_SIGNATURES_PREFIX}/{repo_flat}/{today}/{sig_hash}.json"


def test_known_repeat_signature_with_fix_pr_skips_launch(monkeypatch):
    launched = []

    def _launch(types_, subnets, **kw):
        launched.append(True)
        return "i-new"

    idx = _load(monkeypatch, launch_impl=_launch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    key = _sig_key(idx, "nousergon/alpha-engine-config")
    idx._test_s3._objects[key] = json.dumps({
        "repo": "nousergon/alpha-engine-config",
        "signature_hash": "abc123def456",
        "count": 3,
        "fix_pr": "https://github.com/nousergon/nousergon-data/pull/999",
    }).encode("utf-8")

    out = idx.handler(_event(), None)
    assert out["launched"] is False
    assert out["reason"] == "signature_repeat_skip"
    assert launched == []  # never even attempted a spot launch


def test_new_unknown_signature_still_launches(monkeypatch):
    """No markers at all for (repo, today) — brand-new/unknown failure
    landscape — must launch normally (coverage beats dedup)."""
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )
    out = idx.handler(_event(), None)
    assert out["launched"] is True
    assert out["reason"] == "launched"


def test_signature_marker_without_fix_pr_still_launches(monkeypatch):
    """A signature IS already recorded today, but no fix_pr yet (still an
    open, unresolved recurrence) — must still launch; only a KNOWN fix
    suppresses the launch."""
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )
    key = _sig_key(idx, "nousergon/alpha-engine-config")
    idx._test_s3._objects[key] = json.dumps({
        "repo": "nousergon/alpha-engine-config",
        "signature_hash": "abc123def456",
        "count": 1,
        "fix_pr": None,
    }).encode("utf-8")
    out = idx.handler(_event(), None)
    assert out["launched"] is True


def test_signature_probe_failure_fails_open_and_still_launches(monkeypatch):
    """Any list/read error on the signature probe must fail OPEN — never
    silently treated as a known repeat (binding guardrail, config#2862)."""
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )

    def _boom(Bucket, Prefix):  # noqa: N803 — boto3 kwarg names
        raise RuntimeError("S3 ListObjectsV2 throttled")

    idx._test_s3.list_objects_v2 = _boom
    out = idx.handler(_event(), None)
    assert out["launched"] is True
    assert out["reason"] == "launched"


def test_malformed_signature_marker_fails_open_and_still_launches(monkeypatch):
    """A marker that fails to parse as JSON must also fail open, not crash
    the dispatch or get silently mis-treated as a repeat."""
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )
    key = _sig_key(idx, "nousergon/alpha-engine-config")
    idx._test_s3._objects[key] = b"{not valid json"
    out = idx.handler(_event(), None)
    assert out["launched"] is True


def test_signature_repeat_skip_does_not_attempt_concurrency_probe_or_ssm(monkeypatch):
    """A signature-repeat skip is decided BEFORE the (repo, sha) concurrency
    probe/spot launch/SSM send — none of those side effects should fire."""
    idx = _load(monkeypatch, env={"CI_WATCH_DISPATCH_ENABLED": "true"})
    key = _sig_key(idx, "nousergon/alpha-engine-config")
    idx._test_s3._objects[key] = json.dumps({
        "fix_pr": "https://github.com/nousergon/nousergon-data/pull/999",
    }).encode("utf-8")

    def _boom_describe(Filters):  # noqa: N803 — boto3 kwarg names
        raise AssertionError("concurrency probe must not run after a signature_repeat_skip")

    idx._test_ec2.describe_instances = _boom_describe
    out = idx.handler(_event(), None)
    assert out["launched"] is False
    assert out["reason"] == "signature_repeat_skip"
    assert idx._test_ssm.sent == []


def test_signature_check_scoped_to_repo_and_today_only(monkeypatch):
    """A fix_pr-bearing marker for a DIFFERENT repo, or a DIFFERENT (past)
    date, must not suppress today's launch for THIS repo."""
    from datetime import datetime, timedelta, timezone

    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-new",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )
    other_repo_key = _sig_key(idx, "nousergon/other-repo")
    idx._test_s3._objects[other_repo_key] = json.dumps({
        "fix_pr": "https://github.com/nousergon/nousergon-data/pull/999",
    }).encode("utf-8")
    yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    stale_key = f"{idx.CI_WATCH_SIGNATURES_PREFIX}/nousergon-alpha-engine-config/{yesterday}/old.json"
    idx._test_s3._objects[stale_key] = json.dumps({
        "fix_pr": "https://github.com/nousergon/nousergon-data/pull/111",
    }).encode("utf-8")

    out = idx.handler(_event(), None)
    assert out["launched"] is True


def test_drill_skips_signature_probe_entirely(monkeypatch):
    """The weekly canary drill must always exercise the real launch pipe —
    it never consults (or is blocked by) the signature control-plane."""
    idx = _load(
        monkeypatch, launch_impl=lambda types_, subnets, **kw: "i-stub",  # noqa: E731
        env={"CI_WATCH_DISPATCH_ENABLED": "true"},
    )

    def _boom_list(Bucket, Prefix):  # noqa: N803 — boto3 kwarg names
        raise AssertionError("drill dispatch must not consult the signature control-plane")

    idx._test_s3.list_objects_v2 = _boom_list
    out = idx.handler({"is_drill": "true"}, None)
    assert out["launched"] is True


def test_dispatch_run_id_export_is_shell_safe_and_optional(monkeypatch):
    index = _load(monkeypatch)
    args = ("repo/name", "a" * 40, "1", "https://example.test/run", "ci", "main", "token")
    command = index._bootstrap_command(*args, dispatch_run_id="ledger/it's-safe.json")
    assert "export OVERSEER_DISPATCH_RUN_ID='ledger/it'\"'\"'s-safe.json'" in command
    assert "export OVERSEER_DISPATCH_RUN_ID=''" in index._bootstrap_command(*args)


def test_handler_threads_dispatch_run_id_from_payload(monkeypatch):
    index = _load(monkeypatch)
    seen = {}

    def _fake_launch(*args, **kwargs):
        seen.update(kwargs)
        return {"launched": True}

    monkeypatch.setattr(index, "_launch_ci_watch_spot", _fake_launch)
    index.handler({"is_drill": "true", "dispatch_run_id": "ledger/k.json"}, None)
    assert seen["dispatch_run_id"] == "ledger/k.json"
    index.handler({"is_drill": "true"}, None)
    assert seen["dispatch_run_id"] == ""
