"""A guard-skipped MorningEnrich is not graded STALE — alpha-engine-config-I11474.

rehearsal-2026-09-23-2: MorningEnrich's stale-overwrite guard correctly
skipped the enrich (its run manifest says ``not_applicable``), and the same
stage then logged ``stage-coverage MorningEnrich: STALE — WHOLLY STALE — 0 of
1 declared artifact(s) refreshed``. The launcher's coverage assertion had no
way to learn the guard fired. The hand-off is now:

1. ``weekly_collector.py --guard-skip-record PATH`` writes the guard's reason
   to PATH iff the mode reported ``status=skipped`` (and removes PATH
   otherwise, so a leftover can never excuse a run that executed).
2. The v1 launcher (``infrastructure/spot_morning_enrich.sh``) staged that
   record and passed the reason to ``krepis.stage_coverage assert
   --not-applicable-reason``. That launcher had no caller and was deleted
   with the v1 DataPhase2/RAGIngestion stages; this file now pins only the
   collector half.
"""

from __future__ import annotations

import weekly_collector

_REASON = (
    "stale_overwrite (polygon target=2026-09-22, ArcticDB SPY last=2026-09-23) — polygon's "
    "T+1 settled day is older than the yfinance EOD row already in ArcticDB"
)


def test_a_guard_skip_writes_the_reason_verbatim(tmp_path):
    record = tmp_path / "skip.txt"
    weekly_collector._write_guard_skip_record(
        str(record), {"mode": "morning_enrich", "status": "skipped", "skip_reason": _REASON},
    )
    assert record.read_text().strip() == _REASON


def test_a_run_that_executed_leaves_no_record_and_clears_a_leftover(tmp_path):
    record = tmp_path / "skip.txt"
    record.write_text("left over from an earlier run\n")
    weekly_collector._write_guard_skip_record(
        str(record), {"mode": "morning_enrich", "status": "ok"},
    )
    assert not record.exists()


def test_a_skip_with_no_reason_is_not_a_declaration(tmp_path):
    record = tmp_path / "skip.txt"
    weekly_collector._write_guard_skip_record(str(record), {"status": "skipped"})
    assert not record.exists()


def test_the_flag_is_parsed(monkeypatch):
    monkeypatch.setattr(
        "sys.argv",
        ["weekly_collector.py", "--morning-enrich", "--guard-skip-record", "/tmp/x.txt"],
    )
    args = weekly_collector._parse_args()
    assert args.guard_skip_record == "/tmp/x.txt"


def test_main_writes_the_record_from_the_run_result(monkeypatch, tmp_path):
    """End to end through main(): the guard's skipped result reaches the file."""
    record = tmp_path / "skip.txt"
    monkeypatch.setattr(
        "sys.argv",
        ["weekly_collector.py", "--morning-enrich", "--guard-skip-record", str(record)],
    )
    monkeypatch.setattr(weekly_collector, "load_config", lambda _p: {"bucket": "b"})

    class _Preflight:
        def __init__(self, *a, **k):
            pass

        def run(self):
            return None

    import preflight

    monkeypatch.setattr(preflight, "DataPreflight", _Preflight)
    monkeypatch.setattr(
        weekly_collector, "run_weekly",
        lambda config, args: {"mode": "morning_enrich", "status": "skipped", "skip_reason": _REASON},
    )
    monkeypatch.setattr(weekly_collector, "get_flow_doctor", lambda: None)
    weekly_collector.main()
    assert record.read_text().strip() == _REASON
