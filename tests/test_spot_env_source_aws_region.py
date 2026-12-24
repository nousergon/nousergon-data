"""Pins the Step Function SSM command blocks against the deprecated .env.

PR 9f (#241) removed the `.env` sourcing from the spot bootstrap in favor
of runtime get_secret() SSM lookups. That correctly handled *secrets*, but
the same `.env` was also the only thing exporting AWS_REGION — a plain env
var (not a secret) that:

  - alpha_engine_lib.preflight.check_env_vars() hard-requires, and
  - boto3 needs as a default region with no .env / ~/.aws/config present.

Result: 2026-05-16 Saturday SF DataPhase1 aborted at preflight with
"required env vars missing: ['AWS_REGION']". The spot launcher scripts
whose ENV_SOURCE export this file also pinned (spot_data_weekly.sh and its
per-stage siblings) were deleted with the v1 DataPhase2/RAGIngestion
stages; what remains guards the Step Function command blocks.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parent.parent
# Step Function definitions whose per-step SSM command blocks formerly sourced
# /home/ec2-user/.alpha-engine.env. The .env-deprecation arc (#890) removed
# that source line; this is the same launch-mechanism regression class the
# spot scripts above guard against — the .env was also the only thing
# exporting AWS_REGION / AWS_DEFAULT_REGION, which lib preflight + boto3
# hard-require in the otherwise-minimal SSM shell.
#
# step_function.json (the WEEKLY SF) added 2026-07-10: its predictor-
# training/model-zoo/backtester command blocks sourced .env the same way the
# daily/eod trading-box blocks did. Its MorningEnrich/DataPhase1/RAGIngestion
# states are NOT part of that population — pre alpha-engine-config-I4442/
# I4497 cutover (2026-08-09) they invoked spot_data_weekly.sh; post-cutover
# they invoke their own dedicated spot_morning_enrich.sh/spot_data_phase1.sh/
# spot_rag_ingestion.sh. Every one of those scripts self-exports the region
# via its own ENV_SOURCE heredoc and never sourced .env directly. The two
# dashboard health-check states likewise never sourced .env.
#
# Rebased 2026-07-15 onto the config#832/I2515 weekly-SF reshape: of the
# original 9 sourcing sites, 6 (PredictorTraining, Backtester,
# PredictorBacktest, PortfolioOptimizerBacktest, Parity, Evaluator) remain in
# step_function.json; the other 3 (ResolveZooSpecs, TrainSpecDispatch,
# ModelZooSelect) were lifted into step_function_modelzoo.json then later
# re-inlined into step_function.json (config#2890). step_function_advisory.json
# (the other child SF split out the same day) never sourced .env — its lifted
# states are the eval-judge/ReportCard/Director chain, none of which ran a
# spot_train.sh/spot_backtest.sh/training.model_zoo shell — so it is
# intentionally NOT added.
_STEP_FUNCTIONS = [
    _REPO_ROOT / "infrastructure" / "step_function_daily.json",
    _REPO_ROOT / "infrastructure" / "step_function_eod.json",
    _REPO_ROOT / "infrastructure" / "step_function.json",
]


def _split_states_array(expr: str) -> list[str]:
    """Split a ``States.Array('...', '...', States.Format(...))`` JSONPath
    intrinsic into its top-level single-quoted string arguments.

    The EOD SF assembles its SSM commands with ``"commands.$": "States.Array(
    ...)"`` instead of a plain ``"commands"`` list — a shape the original
    version of this guard silently skipped, which is exactly the liveness-
    proxy blind spot class: two of the three remaining .env sources lived in
    those blocks and the guard read as green. Nested intrinsics
    (``States.Format('...', $.x)``) contribute their literal text too, which
    is fine for a substring invariant.
    """
    return re.findall(r"'((?:[^'\\]|\\.)*)'", expr)


def _iter_command_blocks(node):
    """Yield every SSM command block in a SF definition, as a list of strings.

    Covers BOTH shapes: a plain ``"commands"`` list, and the JSONPath
    intrinsic ``"commands.$": "States.Array(...)"`` string.
    """
    if isinstance(node, dict):
        cmds = node.get("commands")
        if isinstance(cmds, list) and all(isinstance(c, str) for c in cmds):
            yield cmds
        dynamic = node.get("commands.$")
        if isinstance(dynamic, str):
            yield _split_states_array(dynamic)
        for v in node.values():
            yield from _iter_command_blocks(v)
    elif isinstance(node, list):
        for v in node:
            yield from _iter_command_blocks(v)


@pytest.mark.parametrize("sf", _STEP_FUNCTIONS, ids=lambda p: p.name)
def test_step_function_does_not_source_dotenv(sf: Path):
    """#890: no SSM command block may source the deprecated .env file."""
    definition = json.loads(sf.read_text())
    offenders = [
        (i, c)
        for block in _iter_command_blocks(definition)
        for i, c in enumerate(block)
        if "alpha-engine.env" in c or re.search(r"set -a\b.*\bsource\b", c)
    ]
    assert not offenders, (
        f"{sf.name}: SSM command blocks must not source .env after #890 — "
        "secrets come from get_secret()/SSM at runtime. Offending command(s):\n"
        + "\n".join(f"  {c!r}" for _, c in offenders)
    )


@pytest.mark.parametrize("sf", _STEP_FUNCTIONS, ids=lambda p: p.name)
def test_step_function_blocks_export_region(sf: Path):
    """#890: every SSM command block that runs the python pipeline must export
    AWS_REGION and AWS_DEFAULT_REGION itself, since the .env that used to
    provide them was removed. Guards the same 2026-05-16 DataPhase1 preflight
    regression class as the spot scripts (lib preflight check_env_vars +
    boto3 default region need them in the otherwise-minimal SSM shell).
    """
    definition = json.loads(sf.read_text())
    failures = []
    for block in _iter_command_blocks(definition):
        joined = "\n".join(block)
        # Scope: only the blocks #890 touched — those that formerly sourced
        # .env to run the data/executor pipeline (weekly_collector.py or
        # executor/*), OR the weekly SF's predictor-training/model-zoo/
        # backtester blocks (bash infrastructure/spot_train.sh or
        # spot_backtest.sh, or the model_zoo module invoked directly via
        # krepis.ssm_log_capture — no `.venv/bin/activate` line in that shape).
        # Other pipeline blocks (e.g. the lib trading-calendar check, the
        # dashboard substrate-health check, MorningEnrich/DataPhase1/
        # RAGIngestion which invoke spot_data_weekly.sh and self-export the
        # region via their own ENV_SOURCE heredoc) never sourced .env and are
        # intentionally NOT covered by this invariant.
        touched = (
            "source .venv/bin/activate" in joined
            and ("weekly_collector.py" in joined or "executor/" in joined)
        ) or (
            "infrastructure/spot_train.sh" in joined
            or "infrastructure/spot_backtest.sh" in joined
            # alpha-engine-config-I4442/I4497 SF cutover (2026-08-09,
            # crucible-backtester#631): the backtest-family states moved off
            # the shared spot_backtest.sh monolith onto these five dedicated
            # scripts, which carry the same inline AWS_REGION/
            # AWS_DEFAULT_REGION export — without adding them here this
            # guard would silently stop checking all five states.
            or "infrastructure/spot_backtester.sh" in joined
            or "infrastructure/spot_predictor_backtest.sh" in joined
            or "infrastructure/spot_portfolio_optimizer_backtest.sh" in joined
            or "infrastructure/spot_parity.sh" in joined
            or "infrastructure/spot_evaluator.sh" in joined
            # alpha-engine-config-I4442/I4497 predictor-leg cutover
            # (2026-08-09, crucible-predictor#436+#458): PredictorTraining/
            # TrainSpecDispatch/ModelZooSelect moved off spot_train.sh onto
            # these three dedicated scripts, which carry the same inline
            # AWS_REGION/AWS_DEFAULT_REGION export.
            or "infrastructure/spot_predictor_training.sh" in joined
            or "infrastructure/spot_train_spec_dispatch.sh" in joined
            or "infrastructure/spot_model_zoo_select.sh" in joined
            or "training.model_zoo" in joined
        )
        if not touched:
            continue
        has_region = re.search(r"\bAWS_REGION=us-east-1\b", joined) is not None
        has_default = (
            re.search(r"\bAWS_DEFAULT_REGION=us-east-1\b", joined) is not None
        )
        if not (has_region and has_default):
            failures.append(block)
    assert not failures, (
        f"{sf.name}: every pipeline-running SSM command block must export both "
        "AWS_REGION=us-east-1 and AWS_DEFAULT_REGION=us-east-1 (no .env post-"
        f"#890). {len(failures)} block(s) missing them."
    )
