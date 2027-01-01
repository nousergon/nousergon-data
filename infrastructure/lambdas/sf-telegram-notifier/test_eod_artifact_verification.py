"""Unit tests for eod_artifact_verification.py (alpha-engine-config#5289)."""

from __future__ import annotations

from unittest.mock import MagicMock

from eod_artifact_verification import (
    COMPLETION_MARKER_KEY_TEMPLATE,
    EodArtifactStatus,
    S3_BUCKET,
    format_eod_artifact_lines,
    verify_eod_artifacts,
)


class _NotFound(Exception):
    def __init__(self):
        self.response = {
            "Error": {"Code": "404"},
            "ResponseMetadata": {"HTTPStatusCode": 404},
        }


class _Throttled(Exception):
    def __init__(self):
        self.response = {
            "Error": {"Code": "ThrottlingException"},
            "ResponseMetadata": {"HTTPStatusCode": 400},
        }


def _s3_with(*, head_ok=True):
    s3 = MagicMock()
    if head_ok:
        s3.head_object.return_value = {}
    else:
        s3.head_object.side_effect = _NotFound()
    return s3


def test_verify_returns_none_when_run_date_unresolved():
    assert verify_eod_artifacts(MagicMock(), None) is None


def test_marker_alone_is_sufficient():
    s3 = _s3_with(head_ok=True)
    status = verify_eod_artifacts(s3, "2026-08-08")
    assert status.all_present is True
    s3.head_object.assert_called_once_with(
        Bucket=S3_BUCKET,
        Key=COMPLETION_MARKER_KEY_TEMPLATE.format(run_date="2026-08-08"),
    )
    s3.get_object.assert_not_called()


def test_marker_missing():
    s3 = _s3_with(head_ok=False)
    status = verify_eod_artifacts(s3, "2026-08-08")
    assert status.completion_marker_present is False
    assert status.all_present is False


def test_head_object_non_404_error_fails_toward_absent_not_raise():
    s3 = MagicMock()
    s3.head_object.side_effect = _Throttled()
    status = verify_eod_artifacts(s3, "2026-08-08")
    assert status.completion_marker_present is False


def test_format_lines_healthy_is_one_line():
    status = EodArtifactStatus("2026-08-08", True)
    lines = format_eod_artifact_lines(status)
    assert len(lines) == 1
    assert "✓" in lines[0]
    assert "2026-08-08" in lines[0]


def test_format_lines_missing_marker_names_it():
    status = EodArtifactStatus("2026-08-08", False)
    lines = format_eod_artifact_lines(status)
    assert any("_sf_completion marker for 2026-08-08" in line for line in lines)
    assert not any("eod_pnl.csv row" in line for line in lines)


def test_format_lines_none_status_is_unverified():
    lines = format_eod_artifact_lines(None)
    assert any("ARTIFACTS UNVERIFIED" in line for line in lines)
