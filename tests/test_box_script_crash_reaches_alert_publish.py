"""A box script's crash must reach ``krepis.alerts.publish``.

flow-doctor used to turn a data-collection script's ERROR lines and crashes
into alerts. Its replacement is ``setup_logging(name, alert_source=...)`` at
module top plus ``guard_entrypoint()`` around ``main()``. Without either, a
deployed preflight that raises ends the process with nothing in the alert
log. This drives ``python -m rag.preflight`` as the box runs it
(ALPHA_ENGINE_DEPLOYED=1, a required env var missing) with the publisher
mocked, and checks the crash is published under the script's source.
"""
from __future__ import annotations

import logging
import runpy
import sys
from unittest import mock

import pytest


def test_a_deployed_preflight_crash_is_published_under_its_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALPHA_ENGINE_DEPLOYED", "1")
    monkeypatch.delenv("AWS_LAMBDA_FUNCTION_NAME", raising=False)
    monkeypatch.delenv("FLOW_DOCTOR_ENABLED", raising=False)
    for name in ("VOYAGE_API_KEY", "FINNHUB_API_KEY", "EDGAR_IDENTITY", "RAG_DATABASE_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delitem(sys.modules, "rag.preflight", raising=False)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    publish = mock.MagicMock()
    try:
        with mock.patch("krepis.alerts.publish", publish), pytest.raises(BaseException) as raised:
            runpy.run_module("rag.preflight", run_name="__main__")
    finally:
        root.handlers[:] = saved_handlers
        root.setLevel(saved_level)

    assert not isinstance(raised.value, SystemExit) or raised.value.code != 0
    sources = {c.kwargs["source"] for c in publish.call_args_list}
    assert sources == {"data-collection/log/rag-preflight"}
    texts = [c.args[0] for c in publish.call_args_list]
    assert any(t.startswith(f"Uncaught {type(raised.value).__name__}") for t in texts), texts
