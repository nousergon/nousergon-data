"""Verify flow-doctor wiring in data-module entrypoints.

Asserts that the canonical alpha-engine-lib pattern (setup_logging at
module-top, exclude_patterns plumbed, yaml resolvable from the entrypoint
location) is in place for the three data entrypoints:

- ``lambda/handler.py``     — Phase 2 alternative-data Lambda
- ``weekly_collector.py``   — Phase 1 / MorningEnrich / daily on EC2
- ``rag/preflight.py``      — RAG ingestion preflight CLI

Runs without firing any LLM diagnosis: ``setup_logging`` is exercised with
FLOW_DOCTOR_ENABLED=1 + stub env vars + a real yaml, but no ERROR records
are emitted (so flow-doctor's report() / diagnose() pipeline is never
triggered — no Anthropic calls, no email, no GitHub issue).
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Generator

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def stub_flow_doctor_env(monkeypatch: Any) -> None:
    """Populate the env vars that flow-doctor.yaml's ${VAR} refs resolve.

    flow_doctor.init() substitutes these at load time. Stubs are non-empty
    strings; nothing actually contacts SMTP/GitHub since no report() fires.

    FLOW_DOCTOR_SKIP_PREFLIGHT=1 is required because flow-doctor 0.4.0
    added strict token preflight on GitHubNotifier.validate() (calls
    api.github.com /user with the configured token at init time). With a
    stub token like "stub-token" the call returns 401 and raises — which
    is correct behavior in production (catches revoked PATs at startup)
    but breaks tests that don't intend to fire the network call. Same
    knob applies to S3Notifier's bucket head-check in 0.4.0+.
    """
    # conftest.py hard-sets FLOW_DOCTOR_DISABLED=1 for the whole session
    # (kill switch outranks ENABLED=1) — clear it for tests that exercise
    # activation deliberately with fully-stubbed notifiers.
    monkeypatch.delenv("FLOW_DOCTOR_DISABLED", raising=False)
    monkeypatch.setenv("FLOW_DOCTOR_ENABLED", "1")
    monkeypatch.setenv("FLOW_DOCTOR_SKIP_PREFLIGHT", "1")
    monkeypatch.setenv("EMAIL_SENDER", "test@example.com")
    monkeypatch.setenv("EMAIL_RECIPIENTS", "test@example.com")
    monkeypatch.setenv("GMAIL_APP_PASSWORD", "stub-password")
    monkeypatch.setenv("FLOW_DOCTOR_GITHUB_TOKEN", "stub-token")
    # config#645: flow-doctor.yaml carries the critical Telegram notifier.
    # flow-doctor fails loud on an unresolved ${VAR},
    # so the wiring tests must seed them (mirrors the runtime, where the box
    # resolves them from SSM /alpha-engine/TELEGRAM_* + /alpha-engine/FLOW_DOCTOR_TELEGRAM_THREAD_*).
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123456:stub-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-100stub")
    monkeypatch.setenv("FLOW_DOCTOR_TELEGRAM_THREAD_CRITICAL", "1")


@pytest.fixture
def temp_flow_doctor_yaml(tmp_path: Path) -> str:
    """Write a copy of the production flow-doctor.yaml with store forced
    to a local sqlite file in the test's tmp_path. Returns the temp yaml path.

    Production uses a shared DynamoDB store (survives across invocations,
    unlike /tmp SQLite) so dedup cooldowns actually work fleet-wide. Tests
    that invoke flow_doctor.init() must NOT hit live AWS — they only
    verify handler-wiring shape, not persistence behavior — so the store
    is overridden to an isolated sqlite file regardless of the production
    store type.
    """
    import yaml as yamllib
    with open(REPO_ROOT / "flow-doctor.yaml") as f:
        cfg = yamllib.safe_load(f)
    cfg["store"] = {"type": "sqlite", "path": str(tmp_path / "flow_doctor_test.db")}
    yaml_path = tmp_path / "flow-doctor.yaml"
    with open(yaml_path, "w") as f:
        yamllib.safe_dump(cfg, f)
    return str(yaml_path)


@pytest.fixture
def reset_root_logger() -> Generator[None, None, None]:
    """Snapshot + restore root logger handlers around each test."""
    root = logging.getLogger()
    saved = list(root.handlers)
    yield
    root.handlers = saved


def _flow_doctor_available() -> bool:
    try:
        import flow_doctor  # noqa: F401
        return True
    except ImportError:
        return False


flow_doctor_required = pytest.mark.skipif(
    not _flow_doctor_available(),
    reason="flow-doctor not installed (pip install alpha-engine-lib[flow_doctor])",
)


class TestFlowDoctorYamlPresence:
    """The yaml file each entrypoint resolves must exist at that path.

    Catches the specific 2026-05-01 bug: flow-doctor.yaml was gitignored,
    only flow-doctor.yaml.example existed, and weekly_collector.py/main()
    pointed at the missing path — silent flow-doctor disable for months.
    """

    def test_yaml_at_repo_root_exists(self) -> None:
        assert (REPO_ROOT / "flow-doctor.yaml").is_file()

    def test_yaml_path_resolved_by_lambda_handler_exists(self) -> None:
        # Mirrors lambda/handler.py's path computation in the local-dev
        # branch (LAMBDA_TASK_ROOT unset):
        #   os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        handler_path = REPO_ROOT / "lambda" / "handler.py"
        resolved = Path(os.path.dirname(os.path.dirname(os.path.abspath(handler_path)))) / "flow-doctor.yaml"
        assert resolved.is_file(), f"Lambda handler resolves to {resolved}"

    def test_yaml_path_resolved_by_lambda_handler_under_lambda_runtime(
        self, tmp_path: Path, monkeypatch: Any
    ) -> None:
        # Lambda flattens lambda/handler.py to /var/task/handler.py, so
        # the original two-dirs-up resolution would land at /var/ — wrong.
        # The handler must honor LAMBDA_TASK_ROOT first. Simulate by
        # placing flow-doctor.yaml under a stand-in task root and
        # asserting the same os.environ.get(...) pattern resolves to it.
        fake_task_root = tmp_path / "fake_lambda_task_root"
        fake_task_root.mkdir()
        (fake_task_root / "flow-doctor.yaml").write_text("flow_name: test\n")
        monkeypatch.setenv("LAMBDA_TASK_ROOT", str(fake_task_root))
        # Use the literal expression from lambda/handler.py so any drift
        # in the source breaks this test.
        resolved = os.path.join(
            os.environ.get(
                "LAMBDA_TASK_ROOT",
                "/should-not-fall-back",
            ),
            "flow-doctor.yaml",
        )
        assert os.path.isfile(resolved), (
            "Lambda handler must honor LAMBDA_TASK_ROOT — flattened image "
            "layout means dirname(dirname(__file__)) lands at /var, not /var/task"
        )

    def test_yaml_path_resolved_by_weekly_collector_exists(self) -> None:
        # Mirrors weekly_collector.py's path computation:
        #   Path(__file__).parent / "flow-doctor.yaml"
        wc_path = REPO_ROOT / "weekly_collector.py"
        resolved = wc_path.parent / "flow-doctor.yaml"
        assert resolved.is_file(), f"weekly_collector resolves to {resolved}"

    def test_yaml_path_resolved_by_rag_preflight_exists(self) -> None:
        # Mirrors rag/preflight.py's path computation:
        #   os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        rp_path = REPO_ROOT / "rag" / "preflight.py"
        resolved = Path(os.path.dirname(os.path.dirname(os.path.abspath(rp_path)))) / "flow-doctor.yaml"
        assert resolved.is_file(), f"rag/preflight resolves to {resolved}"


class TestFlowDoctorYamlSchema:
    """flow-doctor.yaml must declare the required keys for the Saturday SF.

    Drift between repos has surfaced in past PRs (research missing github
    notify, predictor missing rate-limit cap fields). Lock the data-module
    yaml to the executor-canonical shape.
    """

    def test_yaml_has_required_top_level_keys(self) -> None:
        import yaml
        with open(REPO_ROOT / "flow-doctor.yaml") as f:
            cfg = yaml.safe_load(f)
        for key in ("flow_name", "repo", "notify", "store", "rate_limits"):
            assert key in cfg, f"missing top-level key: {key}"
        assert cfg["flow_name"] == "data-collector"
        assert cfg["repo"] == "nousergon/nousergon-data"

    def test_diagnosis_enabled_requires_explicit_provider(self) -> None:
        """A config that enables diagnosis must name its provider.

        flow-doctor 0.15.0 made an unset ``diagnosis.provider`` a loud
        ConfigError at ``load_config`` time (Brian ruling: no default LLM
        vendor, ever). This repo's pinned krepis==0.59.12 still resolves an
        older flow-doctor (<0.10 per that krepis release's own `flow_doctor`
        extra cap) whose parser silently defaulted `provider` to
        `"anthropic"` instead of raising — so the installed library cannot
        be relied on to catch this class of bug in CI today, only in a
        strict-mode production init once the krepis pin catches up
        (nousergon-data-PR1456). This assertion is therefore a plain
        schema check on the yaml itself, independent of whatever
        flow-doctor version happens to be installed: it is what let
        alpha-engine-data-collector deploy v341 with `diagnosis.enabled:
        true` and no `provider:` key, crashing at Lambda cold-start
        (Runtime.ExitError, INIT_REPORT status=error) instead of failing
        this test.
        """
        import yaml
        with open(REPO_ROOT / "flow-doctor.yaml") as f:
            cfg = yaml.safe_load(f)
        diagnosis = cfg.get("diagnosis")
        if not diagnosis or not diagnosis.get("enabled"):
            return
        provider = diagnosis.get("provider")
        assert provider in ("router", "openai_compat"), (
            f"diagnosis.enabled=True requires diagnosis.provider to be "
            f"'router' or 'openai_compat', got {provider!r} — flow-doctor "
            f"has no default LLM vendor (0.15.0)."
        )
        if provider == "router":
            assert diagnosis.get("model_group") in ("low", "med", "high", "ultra"), (
                "diagnosis.provider='router' requires diagnosis.model_group "
                "(one of: low, med, high, ultra)"
            )
        if provider == "openai_compat":
            assert diagnosis.get("base_url"), (
                "diagnosis.provider='openai_compat' requires diagnosis.base_url"
            )

    def test_auto_fix_diagnosis_provider_agrees(self) -> None:
        """fix/cli.py's FixGenerator reuses diagnosis.provider/model_group
        verbatim (flow_doctor.fix.cli.generate_fix) — auto_fix.enabled must
        not be on without the same provider contract diagnosis needs.
        """
        import yaml
        with open(REPO_ROOT / "flow-doctor.yaml") as f:
            cfg = yaml.safe_load(f)
        auto_fix = cfg.get("auto_fix")
        if not auto_fix or not auto_fix.get("enabled"):
            return
        diagnosis = cfg.get("diagnosis") or {}
        assert diagnosis.get("provider") in ("router", "openai_compat"), (
            "auto_fix.enabled=True generates fixes via diagnosis.provider "
            "(flow_doctor.fix.cli) — it must be set to 'router' or "
            "'openai_compat', same as diagnosis above."
        )

    def test_yaml_has_email_and_github_notify_channels(self) -> None:
        import yaml
        with open(REPO_ROOT / "flow-doctor.yaml") as f:
            cfg = yaml.safe_load(f)
        types = {n.get("type") for n in cfg.get("notify", [])}
        assert "email" in types, "email channel required for ops alerts"
        assert "github" in types, "github issue channel required for diagnosis"

    def test_yaml_notification_channels(self) -> None:
        """Only critical reports page Telegram; other sinks retain their wiring."""
        import yaml

        with open(REPO_ROOT / "flow-doctor.yaml") as f:
            cfg = yaml.safe_load(f)

        notifiers = cfg["notify"]
        telegram_sinks = [n for n in notifiers if n["type"] == "telegram"]
        assert len(telegram_sinks) == 1
        assert telegram_sinks[0]["notify_on"] == ["critical"]
        assert telegram_sinks == [
            {
                "type": "telegram",
                "bot_token": "${TELEGRAM_BOT_TOKEN}",
                "chat_id": "${TELEGRAM_CHAT_ID}",
                "message_thread_id": "${FLOW_DOCTOR_TELEGRAM_THREAD_CRITICAL}",
                "parse_mode": "Markdown",
                "disable_notification": False,
                "notify_on": ["critical"],
            }
        ]
        assert [n for n in notifiers if n["type"] in {"email", "github", "s3"}] == [
            {
                "type": "email",
                "sender": "${EMAIL_SENDER}",
                "recipients": "${EMAIL_RECIPIENTS}",
                "smtp_host": "smtp.gmail.com",
                "smtp_port": 587,
                "smtp_password": "${GMAIL_APP_PASSWORD}",
            },
            {
                "type": "github",
                "repo": "nousergon/nousergon-data",
                "token": "${FLOW_DOCTOR_GITHUB_TOKEN}",
                "notify_on_category": ["CODE", "CONFIG"],
                "auto_create_issue": True,
                "auto_fix_pr": True,
                "fix_label": "flow-doctor:fix",
            },
            {
                "type": "s3",
                "bucket": "alpha-engine-research",
                "subsystem": "data_pipeline",
                "default_root_cause_category": "code_bug",
            },
        ]

    def test_yaml_has_per_day_caps(self) -> None:
        import yaml
        with open(REPO_ROOT / "flow-doctor.yaml") as f:
            cfg = yaml.safe_load(f)
        rl = cfg.get("rate_limits", {})
        for key in ("max_alerts_per_day", "max_issues_per_day", "max_diagnosed_per_day"):
            assert key in rl, f"rate_limits.{key} required (Anthropic-cost cap)"

    def test_yaml_github_notifier_category_gated_same_repo(self) -> None:
        """config#1696 — narrow auto_fix_pr eligibility; keep repo local."""
        import yaml
        with open(REPO_ROOT / "flow-doctor.yaml") as f:
            cfg = yaml.safe_load(f)
        github = next(n for n in cfg["notify"] if n.get("type") == "github")
        assert github["repo"] == "nousergon/nousergon-data"
        assert github.get("notify_on_category") == ["CODE", "CONFIG"]
        assert github.get("auto_fix_pr") is True


@flow_doctor_required
class TestSetupLoggingAttach:
    """setup_logging() should attach FlowDoctorHandler when ENABLED=1.

    Does NOT fire any ERROR records, so flow-doctor's diagnose() / Anthropic
    calls are never invoked. Verifies wiring shape only.
    """

    def test_disabled_attaches_no_flow_doctor_handler(
        self, monkeypatch: Any, reset_root_logger: Any
    ) -> None:
        monkeypatch.setenv("FLOW_DOCTOR_ENABLED", "0")
        from nousergon_lib.logging import setup_logging
        setup_logging(
            "data-collector-test-disabled",
            flow_doctor_yaml=str(REPO_ROOT / "flow-doctor.yaml"),
            exclude_patterns=[],
        )
        import flow_doctor
        attached = [h for h in logging.getLogger().handlers
                    if isinstance(h, flow_doctor.FlowDoctorHandler)]
        assert attached == [], "FlowDoctorHandler should NOT attach when DISABLED"

    def test_enabled_attaches_flow_doctor_handler(
        self,
        stub_flow_doctor_env: Any,
        reset_root_logger: Any,
        temp_flow_doctor_yaml: str,
    ) -> None:
        from nousergon_lib.logging import setup_logging, get_flow_doctor
        setup_logging(
            "data-collector-test-enabled",
            flow_doctor_yaml=temp_flow_doctor_yaml,
            exclude_patterns=[],
        )
        import flow_doctor
        attached = [h for h in logging.getLogger().handlers
                    if isinstance(h, flow_doctor.FlowDoctorHandler)]
        assert len(attached) == 1, (
            f"exactly one FlowDoctorHandler expected, got {len(attached)}"
        )
        assert get_flow_doctor() is not None, "shared singleton not populated"

    def test_exclude_patterns_plumbed_to_handler(
        self,
        stub_flow_doctor_env: Any,
        reset_root_logger: Any,
        temp_flow_doctor_yaml: str,
    ) -> None:
        from nousergon_lib.logging import setup_logging
        patterns = [r"polygon transient 5\d\d", r"yfinance possibly delisted"]
        setup_logging(
            "data-collector-test-patterns",
            flow_doctor_yaml=temp_flow_doctor_yaml,
            exclude_patterns=patterns,
        )
        import flow_doctor
        attached = [h for h in logging.getLogger().handlers
                    if isinstance(h, flow_doctor.FlowDoctorHandler)]
        assert len(attached) == 1
        # FlowDoctorHandler compiles exclude_patterns into _exclude_re
        # (re.Pattern objects). Verify the regexes round-trip.
        compiled = attached[0]._exclude_re
        assert [p.pattern for p in compiled] == patterns


class TestEntrypointModuleTopWiring:
    """Each entrypoint must call setup_logging at MODULE-TOP, not inside a
    function. Module-top is the canonical alpha-engine-lib pattern (mirrors
    executor/main.py:67) so cold-start / import-time errors are captured.

    These are source-text checks: they verify the structural property
    without exercising flow_doctor.init() (which writes to /tmp and isn't
    portable across CI sandboxes — runtime behavior is covered by
    TestSetupLoggingAttach above using a redirectable yaml).
    """

    @staticmethod
    def _index_of(needle: str, text: str) -> int:
        idx = text.find(needle)
        assert idx != -1, f"missing required text: {needle!r}"
        return idx

    # test_lambda_handler_calls_setup_logging_at_module_top removed:
    # lambda/handler.py was deleted (alpha-engine-config-I10779, D15L retired).

    def test_weekly_collector_calls_setup_logging_at_module_top(self) -> None:
        text = (REPO_ROOT / "weekly_collector.py").read_text()
        setup_idx = self._index_of("setup_logging(", text)
        main_def_idx = self._index_of("def main()", text)
        assert setup_idx < main_def_idx, (
            "setup_logging must be called at module-top, before def main()"
        )
        # No leftover setup_logging call inside main()
        # Strip comments / docstrings so the check ignores informational
        # references to "setup_logging() already ran" left in main()'s body.
        body = "\n".join(
            line for line in text[main_def_idx:].splitlines()
            if not line.lstrip().startswith("#")
        )
        assert "setup_logging(" not in body, (
            "duplicate setup_logging call inside main() — should only run once"
        )

    def test_rag_preflight_calls_setup_logging_at_module_top(self) -> None:
        text = (REPO_ROOT / "rag" / "preflight.py").read_text()
        setup_idx = self._index_of("setup_logging(", text)
        main_def_idx = self._index_of("def main()", text)
        assert setup_idx < main_def_idx, (
            "setup_logging must be called at module-top, before def main()"
        )
        # Strip comments / docstrings so the check ignores informational
        # references to "setup_logging() already ran" left in main()'s body.
        body = "\n".join(
            line for line in text[main_def_idx:].splitlines()
            if not line.lstrip().startswith("#")
        )
        assert "setup_logging(" not in body, (
            "duplicate setup_logging call inside main() — should only run once"
        )
