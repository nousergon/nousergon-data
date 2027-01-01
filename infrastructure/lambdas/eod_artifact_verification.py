"""The notifier and reconcile backstop share the same completion marker check."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

S3_BUCKET = "alpha-engine-research"
EOD_PIPELINE_NAME = "ne-postclose-reconcile-pipeline"
COMPLETION_MARKER_KEY_TEMPLATE = (
    "_sf_completion/" + EOD_PIPELINE_NAME + "/{run_date}.json"
)


def _is_not_found(exc: Exception) -> bool:
    code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))
    status = getattr(exc, "response", {}).get("ResponseMetadata", {}).get(
        "HTTPStatusCode", 0
    )
    return code in {"404", "NoSuchKey", "NotFound"} or status == 404


@dataclass(frozen=True)
class EodArtifactStatus:
    run_date: str
    completion_marker_present: bool

    @property
    def all_present(self) -> bool:
        return self.completion_marker_present


def verify_eod_artifacts(
    s3_client: Any, run_date: str | None
) -> EodArtifactStatus | None:
    """Return None if the date or marker presence cannot be determined."""
    if not run_date:
        return None
    key = COMPLETION_MARKER_KEY_TEMPLATE.format(run_date=run_date)
    try:
        s3_client.head_object(Bucket=S3_BUCKET, Key=key)
    except Exception as exc:  # noqa: BLE001 — only a verified absence permits a retry
        if _is_not_found(exc):
            return EodArtifactStatus(run_date, completion_marker_present=False)
        logger.warning("Completion marker HEAD failed (%s)", type(exc).__name__)
        return None
    return EodArtifactStatus(run_date, completion_marker_present=True)


def format_eod_artifact_lines(status: EodArtifactStatus | None) -> list[str]:
    if status is None:
        return ["⚠️ *ARTIFACTS UNVERIFIED* — could not verify the completion marker"]
    if status.all_present:
        return [f"Artifacts: ✓ completion marker ({status.run_date})"]
    return [
        "⚠️ *ARTIFACT(S) MISSING* — this run did not write:",
        f"  • _sf_completion marker for {status.run_date}",
    ]
