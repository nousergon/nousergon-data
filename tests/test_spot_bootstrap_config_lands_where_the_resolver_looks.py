"""The data-spot dispatcher box must install the collector config where the resolver looks.

Bug class (config#6846, live failure ``watch-rerun-2026-08-10-4``,
2026-08-11T04:44Z): a spot bootstrap staged ``config.yaml`` to a path that
``weekly_collector.load_config`` never searches, so MorningEnrich died on
``FileNotFoundError: Config data/config.yaml not found``. A shell heredoc and a
Python resolver agreeing on a literal path is exactly the coupling nothing else
checks.

The v1 per-stage launchers (``_spot_common.sh``) are retired; the live
collection path (``data-spot-dispatcher``) does not stage through S3: its tail
clones the private config repo, installs the collector config under
``CONFIG_ROOT`` and exports ``NOUSERGON_CONFIG_ROOT``. These tests render that
tail and resolve the config through the real ``load_config`` against a mirror of
the box's paths.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from types import ModuleType

import pytest

_DISPATCHER = Path(__file__).resolve().parents[1] / "infrastructure" / "lambdas" / "data-spot-dispatcher" / "index.py"


def _dispatcher() -> ModuleType:
    spec = importlib.util.spec_from_file_location("_data_spot_index_config_root", _DISPATCHER)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _dispatcher_tail() -> tuple[ModuleType, str]:
    index = _dispatcher()
    return index, index._bootstrap_command("morning-enrich", index._WORKLOADS["morning-enrich"], "tok")


def test_dispatcher_box_installs_the_config_where_load_config_finds_it(tmp_path, monkeypatch):
    import weekly_collector

    index, cmd = _dispatcher_tail()
    (dest,) = re.findall(rf"install -D -m 0644 /home/ec2-user/system-ops/{re.escape(index.CONFIG_PATH)} (\S+)", cmd)
    (root,) = re.findall(r"^export NOUSERGON_CONFIG_ROOT=(\S+)$", cmd, re.M)
    assert root == index.CONFIG_ROOT
    # Mirror the box's paths under tmp_path; load_config resolves exactly the installed file.
    mirror = tmp_path / root.lstrip("/")
    installed = tmp_path / dest.lstrip("/")
    installed.parent.mkdir(parents=True)
    installed.write_text("bucket: example-bucket\n")
    monkeypatch.setenv("NOUSERGON_CONFIG_ROOT", str(mirror))
    assert weekly_collector.load_config() == {"bucket": "example-bucket"}


def test_dispatcher_box_proves_the_config_resolves_before_the_collector_runs():
    index, cmd = _dispatcher_tail()
    export = cmd.index(f"export NOUSERGON_CONFIG_ROOT={index.CONFIG_ROOT}")
    deps = cmd.index("pip install -q -r requirements.txt")
    check = cmd.index('|| fail "config does not resolve from NOUSERGON_CONFIG_ROOT"')
    assert export < deps < check < cmd.index(index._WORKLOADS["morning-enrich"])
    # One log line records which config the run used.
    assert re.search(r"config repo=\S+ commit=\$\(git -C \S+ rev-parse HEAD\) blob=\$\(git hash-object ", cmd)


@pytest.mark.parametrize("workload", ["morning-enrich", "post-market-data", "weekly-phase-one"])
def test_dispatcher_box_never_finds_its_config_by_the_retired_repo_name(workload):
    """Regression: the box must not clone, install or resolve from an
    ``alpha-engine-config`` directory, and must set NOUSERGON_CONFIG_ROOT.
    Issue references (``alpha-engine-config-I<n>``) in comments are not paths."""
    index = _dispatcher()
    cmd = index._bootstrap_command(workload, index._WORKLOADS[workload], "tok")
    assert not re.findall(r"alpha-engine-config(?!-I\d)", cmd)
    assert f"export NOUSERGON_CONFIG_ROOT={index.CONFIG_ROOT}\n" in cmd
