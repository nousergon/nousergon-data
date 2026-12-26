"""
RAG weekly ingestion preflight.

Called at the top of ``run_weekly_ingestion.sh`` before any of the five
ingestion pipelines run. Mirrors the DataPreflight pattern:
connectivity + env-var checks that fail fast and loud instead of
letting the Saturday pipeline run to "success" with empty RAG tables.

Run via ``python -m rag.preflight`` (or equivalent) — raises on any
missing requirement. ``guard_entrypoint`` turns the raised exception into
an alert (krepis.alerts.publish) in a deployed run.
"""

from __future__ import annotations

import logging
import os
import sys

from nousergon_lib.logging import setup_logging, guard_entrypoint
from nousergon_lib.preflight import BasePreflight

# Module-top so any import-time error in BasePreflight is logged; in a
# deployed run every ERROR line becomes an alert under this source.
setup_logging("rag-preflight", alert_source="data-collection/log/rag-preflight")

log = logging.getLogger(__name__)


class RAGPreflight(BasePreflight):
    """Preflight for the RAG weekly ingestion pipeline.

    Required env vars:
    - ``AWS_REGION`` — S3 client region (matches other modules)
    - ``VOYAGE_API_KEY`` — embedding provider for all 5 pipelines
    - ``FINNHUB_API_KEY`` — analyst pipeline's Finnhub adapter (step 7). The
      earnings-transcript step that also used it was retired 2026-09-24
      (alpha-engine-config-I11472).
    - ``EDGAR_IDENTITY`` — SEC EDGAR User-Agent for filings (steps 1, 2)
    - ``RAG_DATABASE_URL`` — postgres+pgvector connection string (all pipelines)

    Required S3 access:
    - bucket reachable for `alpha-engine-research`
    """

    def __init__(self, bucket: str) -> None:
        super().__init__(bucket)

    def run(self) -> None:
        self.check_env_vars(
            "AWS_REGION",
            "VOYAGE_API_KEY",
            "FINNHUB_API_KEY",
            "EDGAR_IDENTITY",
            "RAG_DATABASE_URL",
        )
        self.check_s3_bucket()


def main() -> int:
    """CLI entrypoint invoked by run_weekly_ingestion.sh."""
    # setup_logging already ran at module-top (see comment near the
    # nousergon_lib.logging import).
    bucket = os.environ.get("ALPHA_ENGINE_BUCKET", "alpha-engine-research")
    RAGPreflight(bucket).run()
    log.info("RAG pre-flight OK")
    return 0


if __name__ == "__main__":
    # An uncaught crash becomes an alert before it is re-raised (a no-op
    # outside a deployed run).
    with guard_entrypoint():
        sys.exit(main())
