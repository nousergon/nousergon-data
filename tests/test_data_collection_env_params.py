"""Per-environment parameters of the nousergon-data-collection stack (S-18,
alpha-engine-config-I12506).

Holds four properties:

1. every template parameter carries a declared decision (a new parameter
   without one fails here, not on a deploy);
2. PROD deploys from the template with no registry read; resolved through
   this module, every non-registry parameter is the template default and every
   registry parameter is the registry's role value;
3. STAGING's values come from the registry, never literals, and never name a
   prod store, a prod topic or a schedule that is on;
4. staging rendering refuses while a runtime gap is open, and each gap's probe
   still holds (a closed gap is deleted in the PR that closes it).
5. the data-spot dispatcher defaults its store, run-log bucket and launch
   resources in prod only, and its non-prod store comes from the registry.

The registry is ``tests/fixtures/env_registry.yaml``: made-up values, because
nousergon-lib (since v0.124.344) ships none and the operator's registry is
private. So these tests prove how the module maps roles, not that the private
registry agrees with the template defaults.
"""

from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

import pytest

env = pytest.importorskip("nousergon_lib.env")

REPO = Path(__file__).resolve().parent.parent
FIXTURE_REGISTRY = REPO / "tests" / "fixtures" / "env_registry.yaml"
MODULE_PATH = REPO / "infrastructure" / "data_collection_env_params.py"
STACK_HELPER = REPO / "infrastructure" / "data_collection_stack.py"
DEPLOY_SCRIPT = REPO / "infrastructure" / "deploy-data-collection-stack.sh"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module", autouse=True)
def _fixture_registry():
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv(env.REGISTRY_VAR, str(FIXTURE_REGISTRY))
        yield


def test_fixture_registry_is_valid_and_isolated():
    """What ``python -m nousergon_lib.env check`` checks, on the test registry."""
    assert env.isolation_errors(FIXTURE_REGISTRY, default_only=["stacks.orchestration"]) == []
    assert not re.search(r"(?<![0-9])(?!0{12}|1{12})[0-9]{12}(?![0-9])", FIXTURE_REGISTRY.read_text()), \
        "the test registry holds only the made-up accounts"


@pytest.fixture(scope="module")
def mod():
    return _load("data_collection_env_params", MODULE_PATH)


@pytest.fixture(scope="module")
def stack():
    return _load("data_collection_stack_for_env_params", STACK_HELPER)


@pytest.fixture(scope="module")
def prod():
    return env.resolve("prod")


@pytest.fixture(scope="module")
def staging():
    return env.resolve("staging")


# ── 1. every parameter is declared ───────────────────────────────────────────
def test_every_template_parameter_is_declared(mod):
    r = mod.resolve("prod")
    assert r["undeclared"] == [], f"declare a per-environment decision for {r['undeclared']}"
    assert r["stale"] == [], f"remove declarations for parameters the template dropped: {r['stale']}"


def test_declared_classes_are_known(mod):
    assert {cls for cls, _ in mod.DECLARED.values()} <= {"registry", "state", "deploy", "shared"}


def test_deploy_params_have_no_template_default(mod):
    tpl = mod.template_parameters()
    for name, (cls, _) in mod.DECLARED.items():
        if cls == "deploy":
            assert "Default" not in tpl[name], f"{name} is deploy-computed; a template default would hide a miss"


def test_state_params_are_the_stack_helpers_state_parameters(mod, stack):
    state = {n for n, (cls, _) in mod.DECLARED.items() if cls == "state"}
    shared_states = {"ShadowSamedayState", "ShadowMorningState"}
    assert state | shared_states == set(stack.STATE_PARAMETERS)


# ── 2. prod is unchanged ─────────────────────────────────────────────────────
def test_prod_values_are_the_template_defaults_or_the_registry(mod, prod):
    tpl = mod.template_parameters()
    r = mod.resolve("prod")
    expected = {name: spec["Default"] for name, spec in tpl.items() if "Default" in spec}
    expected["DefinitionS3Bucket"] = prod.bucket("research")
    expected["AlertsTopicName"] = prod.topic("alerts")
    assert {n for n, (cls, _) in mod.DECLARED.items() if cls == "registry"} == {"DefinitionS3Bucket", "AlertsTopicName"}
    assert r["params"] == expected
    assert r["deploy"] == ["DefinitionS3Key"]


def test_prod_states_match_what_the_deploy_script_deploys_today(mod, stack):
    r = mod.resolve("prod")
    fields = stack.deploy_fields()
    for p in stack.STATE_PARAMETERS:
        assert r["params"][p] == fields[f"param-{p}"]


def test_prod_target_is_the_registry_prod_account_and_region(mod, prod):
    assert mod.resolve("prod")["target"] == {
        "account": prod.account,
        "region": prod.region,
        "stack": prod.stack("data_collection"),
    }


def test_prod_has_no_runtime_gaps(mod):
    assert mod.resolve("prod")["gaps"] == []


def test_prod_render_is_every_defaulted_parameter(mod, capsys):
    assert mod.main(["render", "--env", "prod"]) == 0
    rendered = json.loads(capsys.readouterr().out)
    tpl = mod.template_parameters()
    assert rendered == [
        {"ParameterKey": name, "ParameterValue": value} for name, value in mod.resolve("prod")["params"].items()
    ]
    assert [row["ParameterKey"] for row in rendered] == [name for name, spec in tpl.items() if "Default" in spec]


# ── 3. staging comes from the registry ───────────────────────────────────────
def test_staging_target_is_the_staging_account(mod, staging, prod):
    t = mod.resolve("staging")["target"]
    assert t == {"account": staging.account, "region": staging.region, "stack": staging.stack("data_collection")}
    assert t["account"] != prod.account


def test_staging_stages_the_definition_into_its_own_bucket(mod, staging, prod):
    bucket = mod.resolve("staging")["params"]["DefinitionS3Bucket"]
    assert bucket == staging.bucket("crucible")
    assert bucket not in {prod.bucket(role) for role in prod.roles("buckets")}, "staging may write no prod bucket"


def test_staging_alerts_go_to_the_muted_topic(mod, staging, prod):
    topic = mod.resolve("staging")["params"]["AlertsTopicName"]
    assert topic == staging.topic("alerts") == staging.topic("pages_muted"), "staging pages nobody (S-20)"
    assert topic != prod.topic("alerts")


def test_staging_schedules_are_all_off(mod):
    r = mod.resolve("staging")
    tpl = mod.template_parameters()
    states = [n for n, spec in tpl.items() if spec.get("AllowedValues") == ["DISABLED", "ENABLED"]]
    assert states, "the template's schedule-state parameters moved; update this test"
    for name in states:
        assert r["params"][name] == "DISABLED", f"{name} must be born DISABLED in staging"


def test_every_environment_has_a_definition_bucket_role(mod):
    assert set(mod.DEFINITION_BUCKET_ROLE) == set(env.environment_names())


def test_module_carries_no_environment_literals(mod, prod, staging):
    src = MODULE_PATH.read_text(encoding="utf-8")
    tpl = mod.template_parameters()
    for name in ("DefinitionS3Bucket", "AlertsTopicName"):
        assert tpl[name]["Default"] not in src, f"{name}'s prod value is a literal; use the role"
    assert not re.search(r"(?<!\d)\d{12}(?!\d)", src), "an account id literal; resolve it from the registry"
    for e in (prod, staging):
        for role in e.roles("buckets"):
            assert e.bucket(role) not in src, f"bucket literal {e.bucket(role)!r}; use the role"
        for role in e.roles("topics"):
            assert f'"{e.topic(role)}"' not in src, f"topic literal {e.topic(role)!r}; use the role"
    assert "us-east-1" not in src, "a region literal; resolve it from the registry"


def test_staging_has_no_orchestration_stack():
    """S-18 deploys only the data-collection half to staging (design comment, 2026-10-25)."""
    with pytest.raises(env.UnknownRoleError):
        env.resolve("staging").stack("orchestration")


# ── 4. gaps refuse, and each probe still holds ───────────────────────────────
def test_staging_render_refuses_while_gaps_are_open(mod, capsys):
    assert mod.resolve("staging")["gaps"], "no gaps left: drop this test and wire the staging deploy"
    assert mod.main(["render", "--env", "staging"]) == 3
    assert "refusing" in capsys.readouterr().err


def test_staging_render_allow_gaps_is_review_only(mod, capsys):
    assert mod.main(["render", "--env", "staging", "--allow-gaps"]) == 0
    captured = capsys.readouterr()
    keys = [row["ParameterKey"] for row in json.loads(captured.out)]
    assert "DefinitionS3Key" not in keys
    assert captured.err.count("GAP (review only)") == len(mod.RUNTIME_GAPS)


def _gap_rows():
    m = _load("data_collection_env_params_rows", MODULE_PATH)
    return [pytest.param(name, probe, id=name) for name, _why, probe in m.RUNTIME_GAPS if probe is not None]


@pytest.mark.parametrize(("name", "probe"), _gap_rows())
def test_runtime_gap_probe_still_holds(name, probe, prod):
    path, needle, present = probe
    text = (REPO / path).read_text(encoding="utf-8")
    needle = needle.format(research=prod.bucket("research"))
    if present:
        assert needle in text, f"gap {name!r} looks closed ({needle!r} gone from {path}); delete its RUNTIME_GAPS row"
    else:
        assert needle not in text, f"gap {name!r} looks closed ({needle!r} now in {path}); delete its RUNTIME_GAPS row"


def test_gap_names_are_unique(mod):
    names = [name for name, _why, _probe in mod.RUNTIME_GAPS]
    assert len(names) == len(set(names))


def test_cli_table_and_target(mod, capsys, staging):
    assert mod.main(["table", "--env", "staging"]) == 0
    out = capsys.readouterr().out
    assert f"account={staging.account}" in out
    assert out.count("\nGAP ") == len(mod.RUNTIME_GAPS)
    assert mod.main(["target", "--env", "staging"]) == 0
    assert json.loads(capsys.readouterr().out)["stack"] == staging.stack("data_collection")


# ── S-18 slice 2: the deploy path and check-live read the environment ─────────


def _no_gaps(monkeypatch, stack, mod):
    """Stand-in for the day every staging gap is closed."""
    monkeypatch.setattr(mod, "RUNTIME_GAPS", ())
    monkeypatch.setattr(stack, "_env_params", lambda: mod)


def test_prod_env_target_is_the_template_and_needs_no_registry(stack, monkeypatch):
    monkeypatch.delenv("NE_ENV", raising=False)
    monkeypatch.delenv(env.REGISTRY_VAR, raising=False)
    t = stack.env_target()
    f = stack.deploy_fields()
    assert t["env"] == "prod" and t["stack"] == stack.STACK_NAME == f["stack-name"]
    # check-live publishes where the data gate reads: the template's definition bucket.
    assert t["bucket"] == f["definition-bucket"]
    # The overrides are exactly the four states the script always passed, nothing more.
    assert list(t["params"]) == list(stack.STATE_PARAMETERS)
    assert stack.env_fields()["parameter-overrides"] == " ".join(
        f"{p}={f['param-' + p]}" for p in stack.STATE_PARAMETERS)


def test_staging_is_refused_while_any_gap_is_open(stack, mod, monkeypatch, capsys):
    assert mod.RUNTIME_GAPS, "every gap closed: replace this test with the first staging deploy's proof"
    monkeypatch.setenv("NE_ENV", "staging")
    with pytest.raises(stack.EnvRefused, match="runtime gap"):
        stack.env_target()
    assert stack.main(["get", "stack-name"]) == 3
    assert "refusing" in capsys.readouterr().err
    assert stack.main(["check-live", "--no-publish"]) == 2


def test_staging_without_a_registry_refuses_naming_the_variable(stack, mod, monkeypatch, capsys):
    """A non-prod deploy with no NE_ENV_REGISTRY stops before any AWS call."""
    _no_gaps(monkeypatch, stack, mod)
    monkeypatch.delenv(env.REGISTRY_VAR, raising=False)
    monkeypatch.setenv("NE_ENV", "staging")
    with pytest.raises(stack.EnvRefused, match=env.REGISTRY_VAR):
        stack.env_target()
    assert stack.main(["get", "stack-name"]) == 3
    assert env.REGISTRY_VAR in capsys.readouterr().err


def test_staging_target_once_gaps_close_is_its_own_account_stack_and_bucket(stack, mod, staging, monkeypatch):
    _no_gaps(monkeypatch, stack, mod)
    t = stack.env_target("staging")
    assert (t["account"], t["region"], t["stack"]) == (
        str(staging.account), staging.region, staging.stack("data_collection"))
    assert t["bucket"] == staging.bucket("crucible")
    assert {t["params"][p] for p in ("CollectionState", "DailyHealState")} == {"DISABLED"}
    overrides = stack.env_fields("staging")["parameter-overrides"].split()
    assert sorted(o.split("=", 1)[0] for o in overrides) == sorted(mod.resolve("staging")["params"])


def test_check_live_declares_staging_schedules_disabled(stack, mod, monkeypatch):
    _no_gaps(monkeypatch, stack, mod)
    t = stack.env_target("staging")
    tpl = stack.load_template()
    f = stack.deploy_fields()

    class _Cfn:
        def describe_stacks(self, StackName):
            assert StackName == t["stack"]
            return {"Stacks": [{"StackStatus": "UPDATE_COMPLETE", "Tags": [
                {"Key": k, "Value": f[k]} for k in ("template-sha256", "definition-sha256")]}]}

    class _Sched:
        def __init__(self, state):
            self.state = state

        def get_schedule(self, GroupName, Name):
            s = next(x for x in stack.schedules(tpl) if x["name"] == Name)
            state = self.state if s["state_parameter"] in ("CollectionState", "DailyHealState") \
                else s["declared_state"]
            return {"State": state, "ScheduleExpression": s["expression"]}

    assert stack.live_findings(_Cfn(), _Sched("DISABLED"), t) == []
    enabled = stack.live_findings(_Cfn(), _Sched("ENABLED"), t)
    assert enabled and all("DISABLED declared for staging" in x for x in enabled)


def test_deploy_script_takes_every_value_from_the_helper():
    text = DEPLOY_SCRIPT.read_text(encoding="utf-8")
    assert 'NE_ENV="${NE_ENV:-prod}"' in text and "export NE_ENV" in text
    assert '"${OVERRIDES[@]}"' in text and "field param-" not in text
    assert "get-caller-identity" in text  # a non-prod deploy refuses the wrong account


# ── 5. the data-spot dispatcher takes its store, run log and launch from its env ──
DISPATCHER = REPO / "infrastructure" / "lambdas" / "data-spot-dispatcher" / "index.py"
#: Every per-environment value the dispatcher must not default outside prod
#: (the closed gaps dispatcher-store, dispatcher-run-log, dispatcher-launch).
DISPATCHER_PER_ENV = {
    "DATA_COLLECTION_STORE",
    "DATA_COLLECTION_RUN_LOG_BUCKET",
    "DATA_SPOT_SUBNETS",
    "DATA_SPOT_SECURITY_GROUP",
    "DATA_SPOT_KEY_NAME",
    "DATA_SPOT_IAM_PROFILE",
}


def _dispatcher_prod_defaults() -> dict[str, str]:
    import ast

    out: dict[str, str] = {}
    for node in ast.walk(ast.parse(DISPATCHER.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "_per_env":
            var, default = node.args
            out[ast.literal_eval(var)] = ast.literal_eval(default)
    return out


def test_dispatcher_reads_every_per_env_value_through_the_prod_only_default():
    assert set(_dispatcher_prod_defaults()) == DISPATCHER_PER_ENV
    text = DISPATCHER.read_text(encoding="utf-8")
    for var in DISPATCHER_PER_ENV:
        assert f'os.environ.get("{var}"' not in text, f"{var} read with a default that holds in every environment"


def test_dispatcher_commands_name_no_literal_store():
    text = DISPATCHER.read_text(encoding="utf-8")
    assert "--store s3://" not in text
    assert "--store {store}" in text


def test_dispatcher_environment_prod_has_the_dispatchers_prod_default_shape(mod, prod):
    defaults = _dispatcher_prod_defaults()
    env_vals = mod.dispatcher_environment("prod")
    assert env_vals.pop("NE_ENV") == "prod"
    assert set(env_vals) <= set(defaults)
    assert env_vals == {
        "DATA_COLLECTION_STORE": f"s3://{prod.bucket('research')}/{mod.DISPATCHER_STORE_PREFIX}",
        "DATA_COLLECTION_RUN_LOG_BUCKET": prod.bucket("research"),
    }
    # The in-code prod defaults have the same shape: <bucket>/<prefix> and that bucket.
    bucket = defaults["DATA_COLLECTION_RUN_LOG_BUCKET"]
    assert defaults["DATA_COLLECTION_STORE"] == f"s3://{bucket}/{mod.DISPATCHER_STORE_PREFIX}"


def test_dispatcher_environment_staging_writes_only_its_own_bucket(mod, prod, staging):
    env_vals = mod.dispatcher_environment("staging")
    assert env_vals["NE_ENV"] == "staging"
    assert env_vals["DATA_COLLECTION_RUN_LOG_BUCKET"] == staging.bucket("crucible")
    assert env_vals["DATA_COLLECTION_STORE"] == f"s3://{staging.bucket('crucible')}/data_collection"
    assert prod.bucket("research") not in json.dumps(env_vals)
