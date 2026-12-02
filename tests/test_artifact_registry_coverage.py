"""
Artifact-registry coverage CI guard.

Phase 4 of the artifact-freshness-monitor arc (plan doc:
``~/Development/alpha-engine-docs/private/artifact-freshness-monitor-260527.md``).
PR 4 of the 4-PR cascade across ae-data / ae-research / ae-predictor /
ae-backtester. Mirrors the
``alpha-engine-data/tests/test_schema_contract.py`` precedent for
forcing operator attention at every new producer addition.

**What this catches.** A new ``s3.put_object(...)`` or
``s3.upload_file(...)`` site in ae-data production code that hasn't
been registered in
``alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml`` (or
explicitly grandfathered via the registry's ``grandfathered_paths``
block). The producer chokepoint at PR time means the silent
absence-of-artifact bug class (e.g., 2026-05-17→27 pit_parity.json)
can't slip through new code without the operator first deciding
whether the artifact is load-bearing enough to warrant an SLA.

**Why per-file count rather than per-key-template extraction.**
Statically extracting key templates from arbitrary f-string
``put_object(Key=...)`` calls is fragile — keys are often
constructed from surrounding context (loop variables, function args,
config values). Per-file count is **stable across refactors** and
sufficient to force operator review at every new addition. The
operator is the source of truth for "which key does this PUT emit";
the test's job is to ensure the operator can't sleepwalk past adding
one without thinking.

**Sister coverage in the freshness-monitor itself.** This test is
the PR-time chokepoint; runtime validation lives in
``infrastructure/lambdas/freshness-monitor/index.py::load_registry``
(which parses the live registry from S3 and fails the Lambda on a
malformed entry) and in
``alpha-engine-config/scripts/validate_artifact_registry.py`` (PR-time
schema validator on the YAML SoT).
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]

# Per-file PUT-site counts. Pinning enforces operator attention on
# every new producer addition. When a file gains/loses a PUT site:
#   1. Decide whether the new artifact is load-bearing.
#   2. Register it in alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml
#      (or add the prefix to grandfathered_paths with a one-line reason).
#   3. Bump the count here.
# When a file is added/removed wholesale: add/remove the entry below
# AND mirror the registry change.
#
# Captured 2026-05-27. See ``_enumerate_put_sites`` for the scan
# semantics (skips tests/, infrastructure/lambdas/, .claude/,
# rag/pipelines/ ingest-side scripts are scope-exempt — they write
# to RAG-corpus S3 not the freshness-monitored production bucket).
EXPECTED_PER_FILE_PUT_COUNTS: dict[str, int] = {
    # alpha-engine-config-I10769 (data-collector plan P-02) — the `data` gate
    # ladder store: gates/data-phase<N>/{date}/gate.json, gates/ladder.json and
    # gates/board/latest.json under s3://alpha-engine-research/data_collection/,
    # written only by the read-only gate identity. Registered as the
    # `data_collection_gate_ladder` ARTIFACT_REGISTRY row (critical, 26 h) and
    # the `data_collection/gates/` grandfathered prefix (per-date readings).
    "data_gate/store.py": 1,
    # alpha-engine-config-I12023 follow-up — `python -m data_gate
    # preserve-parity-evidence` (data-gate.yml's last step): ONE put_object
    # site, the evidence manifest
    # data_collection/parity_adjudication/{report_day}/evidence/_manifest.json,
    # written only when its content changes. (The retained evidence copies
    # beside it are `copy_object`, which this scan does not count.) Not a
    # freshness artifact — it moves only when a parity breach cites a new
    # version — so it needs a `data_collection/parity_adjudication/`
    # grandfathered_paths entry in ARTIFACT_REGISTRY.yaml, not a registered row.
    "data_gate/parity_evidence.py": 1,
    # alpha-engine-config-I11035 / -I11036, SCHEDULED as of -I11058 — the two
    # phase-exit metric producers, one metric-document PUT each:
    #   metrics/v1_data_stage/executions_since_cutover.json
    #   metrics/executor_profile/collection_writes/latest.json
    # both under s3://alpha-engine-research/data_collection/, read by
    # `data.phase1.v1_data_stage_quiet` and
    # `data.phase2.executor_collection_writes_zero`. Each now has a
    # REGISTERED ARTIFACT_REGISTRY.yaml row — `data_collection_v1_data_stage_
    # quiet_metric` and `data_collection_executor_collection_writes_metric` —
    # landed together with `.github/workflows/phase-exit-metrics.yml`, which
    # runs both daily at 22:00 UTC (90 min before data-gate.yml's 23:30 UTC
    # ladder read; same daily cadence as the rest of the collector's metric
    # documents). This comment used to say "no row yet, deliberately" — that
    # is no longer true; a cadence now runs both producers.
    "data_gate/producers/v1_data_stage.py": 1,
    # 2 since alpha-engine-config-I11063: the same run also PUTs the
    # executor's observed write set to
    # metrics/executor_profile/write_set/latest.json (evidence for the
    # executor role's IAM narrowing; no clause reads it). Grandfathered
    # under `data_collection/metrics/executor_profile/write_set/` in
    # ARTIFACT_REGISTRY.yaml until its first scheduled write lands.
    "data_gate/producers/executor_profile.py": 2,
    # I11689: cloudtrail_evidence latest is registered; per-run proofs share its writer.
    "data_gate/producers/cloudtrail_evidence.py": 1,
    # alpha-engine-config-I11058 — the run-record writer both producers'
    # `main()` calls on both the success AND the error path (execution
    # signal class 1, observability-policy.md §3.1), one PUT call site
    # shared by both. Writes into the already-grandfathered
    # `data_collection/runs/` prefix (see ARTIFACT_REGISTRY.yaml
    # `grandfathered_paths`) under its own per-producer sub-path — not a
    # `data_run_manifest.v1` record (that shape is `collectors/`'s, owned by
    # alpha-engine-config-I10941/I10942/I10939), so no new registry row.
    "data_gate/producers/_run_record.py": 1,
    # alpha-engine-config-I10788 — the third phase-exit-metrics.yml producer,
    # scheduled as its `cost_monthly` job: one metric-document PUT,
    # data_collection/metrics/cost/monthly/latest.json (plus the shared
    # _run_record.py PUT above, already counted there). GRANDFATHERED in
    # alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml
    # (`data_collection/metrics/cost/monthly/`), not REGISTERED like its two
    # siblings, because no CUR/Data Export exists in the account yet
    # (alpha-engine-config-I11272) — re-evaluate for a REGISTERED row once
    # that lands and a scheduled run first writes the key.
    "data_gate/producers/cost_monthly.py": 1,
    # alpha-engine-config-I11189 deliverable 2 — the fourth phase-exit-metrics.yml
    # producer, scheduled as its `trigger_observation` job: one metric-document
    # PUT, data_collection/metrics/trigger_observation/latest.json (plus the
    # shared _run_record.py PUT above), read by data.phase1.triggers_reconciled.
    # GRANDFATHERED in alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml
    # (`data_collection/metrics/trigger_observation/`) until its IAM grant is
    # applied and a scheduled run first writes the key — the same posture
    # cost_monthly.py took — then re-evaluated for a REGISTERED row.
    "data_gate/producers/trigger_observation.py": 1,
    # alpha-engine-config-I10788 A9 (plan P-22) - the data.pages.monthly
    # producer: one PUT call site writing data_collection/metrics/pages/monthly/
    # latest.json (plus, on days 1-3 of a month, the closed previous month as
    # {YYYY-MM}.json under the same prefix), plus the shared _run_record.py PUT.
    # Needs a grandfathered_paths row for data_collection/metrics/pages/monthly/
    # in alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml before it is
    # scheduled, like trigger_observation.py; REGISTERED once a run first writes.
    "data_gate/producers/pages_monthly.py": 1,
    # alpha-engine-config-I11076 (option A) — the daily corporate-action scan
    # manifest, corporate_actions/scans/{D}.json in the research bucket,
    # written by MorningEnrich for today's session and the enriched one. Read
    # by crucible-trader's reconciler; its absence already degrades loud there
    # (every holding is reported unchecked). The ARTIFACT_REGISTRY row rides
    # an alpha-engine-config PR; pinned here so the guard is honest either way.
    "corporate_actions/scan_manifest.py": 1,
    # alpha-engine-config-I10789 (P-22) — the SLO emitter: ONE `put_bytes`
    # site (the PUT is routed through `data_gate.store`, so the run record via
    # `_StoreS3Adapter.put_object` is not a direct boto3 site) writing the
    # sixteen data_collection/metrics/slo/{freshness,completeness}/<family>/
    # latest.json documents the data.slo.* clauses read. GRANDFATHERED in
    # alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml
    # (`data_collection/metrics/slo/`, alpha-engine-config-PR11962) until its
    # IAM grant and scheduled job land — the trigger_observation posture.
    "data_gate/producers/slo.py": 1,
    # alpha-engine-config-I10795 (A3 part 2, the receipt WRITER) — one PUT
    # site, the per-unit console reachability receipt
    # data_collection/console_entity/<unit_id>/latest.json read by the 42
    # `console_entity` clauses (plus the shared _run_record.py PUT, counted
    # there). Runs on the console box, not in Actions. Its ARTIFACT_REGISTRY
    # entry (`data_collection/console_entity/` grandfathered) rides an
    # alpha-engine-config PR with the schedule; pinned here so the guard is
    # honest in the meantime.
    "data_gate/producers/console_entity.py": 1,
    # alpha-engine-config-I11312 — the on-spot FULL-profile preflight pass's
    # observe-mode verdict, one object per execution under
    # health/weekly_preflight_on_spot/<run_date>/<execution>.json. GRANDFATHERED
    # in alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml (variable
    # cardinality); re-evaluate for a REGISTERED row at promotion to halting.
    "sf_preflight_on_spot.py": 1,
    # alpha-engine-config-I10780 (data-collector plan P-13) — the EOD-spine
    # cardinality guard's single daily reading,
    # s3://alpha-engine-research/data_collection/metrics/eod_completeness/{trading_day}.json
    # (`validators/expectations.py::publish_completeness_metric`), read by
    # `data_gate/clauses.py`'s `data.D20.completeness` clause. Needs an
    # ARTIFACT_REGISTRY.yaml row (or grandfathered_paths entry) in
    # alpha-engine-config — tracked as a follow-up rather than opened from
    # here, so this repo's guard is honest about the new PUT site either way.
    "validators/expectations.py": 1,
    # alpha-engine-config-I9256 — the macro-series repair CLI. Its single PUT
    # site rewrites an EXISTING registered artifact,
    # s3://alpha-engine-research/reference/price_cache/{symbol}.parquet, whose
    # freshness is already watched via PRICE_CACHE_FRESHNESS_SENTINEL_KEY. No
    # new artifact and no new registry row: this is an idempotent repair path
    # for a symbol the weekly refresh already owns, so it is pinned here at its
    # true count rather than registered or grandfathered.
    "builders/repair_macro_series.py": 1,
    # alpha-engine-config-I7167 — the stage-output assertion's own verdict,
    # s3://alpha-engine-research/_stage_outputs/{pipeline}/{run_date}.json.
    # One PUT per weekly run, from the health-observe tail.
    #
    # Freshness-relevant, so it is a registry row rather than a grandfathered
    # prefix: this sweep is what catches a weekly stage that ran, exited 0 and
    # wrote nothing (five such stages on the 2026-08-08 run, which terminated
    # SUCCEEDED with none of them visible anywhere). A detector whose own
    # silence is undetected is that same defect one layer up, so its verdict
    # key is watched exactly like any other producer's output. The row rides
    # alpha-engine-config-PR7225; pinned here so this repo's guard is honest
    # about the new PUT site either way.
    "validators/stage_output_sweep.py": 1,
    # alpha-engine-config-I6751 — the distilled alert-tier registry,
    # s3://alpha-engine-research/overseer/alert_tier_registry.json. One PUT per
    # publish run (on merge, plus the daily --assert-in-sync arm).
    #
    # Freshness-relevant, so it is a registry row rather than a grandfathered
    # prefix, and this artifact is the sharpest case for that treatment in the
    # whole table: `krepis.alerts` reads it to decide DELIVERY. A stale document
    # does not degrade a report someone reads later — it silently routes live
    # pages by an obsolete tier map, which is the failure this whole epic exists
    # to end. The consumer's own posture is fail-loud-to-PAGE when the document
    # cannot be read, so an ABSENT key is safe; a SILENTLY OLD one is not, and
    # only freshness catches that. The row rides an alpha-engine-config PR;
    # pinned here first so this repo's guard is honest about the new PUT site
    # either way, per the I5718 and I7167 precedent above.
    # check-live verdict -> data_collection/deploy/check-live/latest.json, read
    # by the data gate (alpha-engine-config-I10870). Its ARTIFACT_REGISTRY row
    # is owned by the registry sibling and is named as outstanding in the PR.
    "infrastructure/data_collection_stack.py": 1,
    "infrastructure/overseer/publish_alert_tier_registry.py": 1,
    # alpha-engine-config-I8189 — the declared-pause lane set,
    # s3://alpha-engine-research/ops/checks/automation-pause-reconcile/paused_lanes.json.
    # One PUT per daily pause-reconcile.yml run (09:50 UTC), from
    # `publish_paused_lanes()`, called right after the existing `publish()`
    # call in `main()`. Registered rather than grandfathered — a stale/absent
    # copy silently reproduces I8189 in the consumer (crucible-evaluator's
    # groom tile falls back to inferring "did not run" from absent
    # artifacts). The row rides alpha-engine-config-PR8199; pinned here so
    # this repo's guard is honest about the new PUT site either way.
    "infrastructure/pause_reconcile.py": 1,
    # alpha-engine-config-I7249 — the daily all-stage --preflight-only sweep's
    # own outputs, written by AwsSurface.put_json/put_text from emit():
    #   _preflight_sweep/{run_id}/report.json   (the run's durable record)
    #   _preflight_sweep/latest.json            (console + descriptor pointer)
    #   _preflight_sweep/last_clean.json        (advanced ONLY on an all-pass run)
    #   _preflight_sweep/{run_id}/stages/*.log  (per-stage evidence)
    #   ops/checks/ae-preflight-*/latest.json   (one console row per stage)
    #
    # Same argument as the stage-output sweep above, on the other axis: this is
    # the detector for whether each weekly stage CAN START, and a detector whose
    # own silence goes unnoticed is the defect it exists to catch, one layer up.
    # Its deadman (alpha-engine-preflight-sweep-no-run, TreatMissingData
    # breaching) covers total silence; this pin keeps the PUT sites honest.
    #
    # 2 = the put_json/put_text call sites the scanner counts, not the number
    # of objects a run writes: emit() loops one put_json over the per-stage
    # console rows, and the report/latest/last_clean writes share a call site.
    "infrastructure/preflight_sweep.py": 2,
    "builders/_price_cache_writeboth.py": 2,
    # alpha-engine-config-I13044: per-ticker hold records under
    # data_quality/ticker_holds/{TICKER}.json, opened by daily_append on an
    # unexplained split-like pure append and cleared on restatement or by an
    # operator. Event-driven, variable cardinality: grandfathered_paths entry
    # in ARTIFACT_REGISTRY.yaml, no SLA row.
    "builders/ticker_holds.py": 1,
    # universe_freshness.json + weekly/<date>/manifest.json (schema_drift_incidents,
    # config#1150) + feature_store/_freshness.json (ArcticDB freshness-monitor
    # sentinel, config#1787 — Brian's 2026-07-08 Option-B ruling: registered as
    # an ORDINARY S3 ArtifactSpec in ARTIFACT_REGISTRY.yaml, no changes to
    # nousergon_lib.artifact_freshness or its probe machinery).
    "builders/daily_append.py": 5,
    # 3 -> 4 on alpha-engine-config-I2702 (2026-07-15): a second, separate
    # freshness sentinel — feature_store/_macro_freshness.json — written
    # after the macro/SPY readback-verification block succeeds. Deliberately
    # NOT the same key as the existing feature_store/_freshness.json sentinel
    # above: the universe writer and the macro writer fire on different code
    # paths/cadences, and sharing one key would let whichever write lands
    # last silently mask the other (see MACRO_FRESHNESS_SENTINEL_KEY's module
    # docstring). Consumed by the new
    # infrastructure/lambdas/eod-precondition-probe Lambda — the EOD SF's
    # verify-by-artifact precondition probe, replacing the old
    # $.data_spot_error launch-phase flag test at CheckSkipEODReconcile.
    # FOLLOW-UP (tracked, not yet done in this PR — cross-repo, private):
    # register feature_store/_macro_freshness.json in alpha-engine-config/
    # private-docs/ARTIFACT_REGISTRY.yaml alongside the existing
    # feature_store/_freshness.json entry.
    # 4 -> 5 on config#3237 (2026-07-22): a third freshness sentinel —
    # feature_store/_universe_close_freshness.json — written after
    # _scan_universe_and_emit_freshness_receipt's readback confirms each
    # in-scope symbol's run_date-EXACT row (distinct from the loose
    # N-trading-day receipt above). Consumed by
    # infrastructure/lambdas/eod-precondition-probe, ANDed with the macro
    # sentinel's check (2026-07-21 config#3236: a 100% universe-append
    # failure alongside a healthy macro sentinel previously produced a false
    # precondition_met=true). Registered as feature_store_universe_close_
    # freshness_sentinel in alpha-engine-config/private-docs/
    # ARTIFACT_REGISTRY.yaml alongside feature_store_freshness_sentinel.
    # builders/migrate_universe_crsp_basis_audit/{ts}.json — the per-ticker CRSP
    # reconciliation REPORT (corporate-actions PR7-7a, config#1434). Like the
    # other one-off migration-audit PUTs (feature_order / vwap below), this is an
    # EVENT-DRIVEN operator-run artifact, NOT a periodic freshness-SLA artifact:
    # there is no cadence to monitor and the migration is a manual spot run, so it
    # is grandfathered out of ARTIFACT_REGISTRY.yaml (no freshness row) — pinned
    # here only to force operator review of the new PUT site. Since
    # alpha-engine-config-I12684 the same one site (`_put_json`) also writes the
    # per-library pass receipt `..._audit/verified/<library>.json`, under the
    # same prefix and on the same event (a passing --apply build).
    "builders/migrate_universe_crsp_basis.py": 1,
    "builders/migrate_universe_feature_order.py": 1,
    # overseer/_control/completed/arctic-migration-<head>.json — the migration
    # runner's per-run completion marker (alpha-engine-config-I3242). Like the
    # alert-drain/sf-watch completion markers it mirrors (also unregistered),
    # this is an EVENT-DRIVEN dispatch-control artifact (written once per
    # merge-triggered migration run), NOT a periodic freshness-SLA artifact —
    # ARTIFACT_REGISTRY.yaml carries only cadence/SLA rows, so like the
    # migrate_universe_* audit PUTs above it is grandfathered out of the
    # registry and pinned here only to force operator review of any new PUT
    # site in the runner.
    "scripts/run_arctic_migrations.py": 1,
    # rag/watermarks/v1/{source}.json — per-source ingestion watermarks
    # (alpha-engine-config-I5701): last CONFIRMED ingest per
    # (ticker, doc_type), so the news fetch pays the vendor for the GAP
    # instead of the whole 168h window (rag-corpus-policy.md §2.2).
    # OPERATIONAL STATE, not a freshness-SLA artifact — grandfathered in
    # ARTIFACT_REGISTRY.yaml under prefix "rag/watermarks/" because the
    # staleness direction is SAFE: the resolver treats an unreadable or absent
    # store as "everything outstanding" and OVER-fetches, so a stale store
    # costs one redundant sweep and can never open a silent coverage hole.
    # Health for this mechanism is skipped_at_watermark in
    # run_news_pipeline's RUN STATS line (policy §5), not artifact age.
    "rag/pipelines/_watermarks.py": 1,
    # rag/corpus_freshness/latest.json — the freshness verdict published by
    # the assertion that REPLACED the inline weekly news fetch
    # (alpha-engine-config-I5702). Registered with a real SLA row in
    # ARTIFACT_REGISTRY.yaml (artifact_id: rag_corpus_freshness), NOT
    # grandfathered like its sibling rag/watermarks/ prefix: a stale verdict
    # means the assertion itself stopped running — nobody is checking whether
    # the corpus is warm — and nothing else surfaces that.
    "rag/pipelines/assert_corpus_freshness.py": 1,
    # health/rag_ingestion_progress/{run_date}.json — per-step progress
    # telemetry written by the weekly RAG ingestion pipeline
    # (alpha-engine-config-I2966, Brian directive 2026-07-18).
    #
    # GRANDFATHERED OUT of ARTIFACT_REGISTRY.yaml, deliberately, and this is
    # the reconciliation of a contradiction that cost 14 CRITICAL pages
    # (alpha-engine-config-I7603). A registry row for this artifact WAS
    # merged in alpha-engine-config on 2026-07-23 carrying
    # `sla_minutes_after_cron: 360`, while this producer — the only writer —
    # was still on an unopened branch and declared itself fire-and-forget.
    # The two halves asserted opposite things about the same key: one that
    # the artifact is late if it misses a six-hour SLA, the other that
    # losing a tick is acceptable by design. The row won by default because
    # it was the half that shipped, and it escalated warning->critical on
    # miss-count every sweep for 26 days for an artifact with no writer at
    # all. The row was withdrawn on 2026-08-18 and is NOT reinstated here.
    #
    # The producer's declaration is the correct one: this is telemetry ABOUT
    # the pipeline (step, label, timestamp — a live readout for the Fleet
    # Status console), not pipeline output anything downstream consumes. Its
    # PUT is fail-soft by design, so there is no SLA that could honestly be
    # asserted over it. Same precedent as the rag/watermarks/ store above.
    #
    # The health signal for THIS mechanism is the RAGIngestion stage's own
    # completion, which is already registered and already monitored. If a
    # progress readout is ever wanted as a monitored artifact, the fail-soft
    # PUT has to become a hard one FIRST — the SLA follows the durability
    # guarantee, never the other way round.
    "rag/pipelines/emit_progress.py": 1,
    "builders/migrate_universe_vwap.py": 1,
    "builders/prune_delisted_tickers.py": 1,
    # builders/backfill_delisted_audit/{date}-{HHMMSSZ}.json — per-run audit record for
    # the config#1943 Leg-3 backfill (data#712). Same pattern as prune_delisted_tickers.py's
    # builders/prune_audit/ write directly above: an EVENT-DRIVEN, operator-triggered audit
    # of a one-off/occasional manual run, NOT a periodic freshness-SLA artifact — there is no
    # cadence to monitor (this builder has no scheduled trigger; Brian runs it by hand), so
    # per that established precedent it is grandfathered out of ARTIFACT_REGISTRY.yaml (no
    # freshness row, not even in grandfathered_paths — mirrors prune_delisted_tickers.py's own
    # audit, which also carries no registry row), pinned here only to force operator review of
    # the new PUT site.
    "builders/backfill_delisted_history.py": 1,
    "collectors/alternative.py": 3,
    # data/sub_industry_map.json + reference/price_cache/sub_industry_map.json
    # (config#934 narrow slice, 2026-07-09): additive GICS sub-industry capture
    # alongside the existing sector_map.json dual-write (1 new put_object call
    # site, textually — it writes both paths in a loop). No consumer exists yet
    # (nothing downstream reads it — the cross-repo sub-sector-benchmark/
    # crucible-predictor feature-wiring scope is unstarted, still gated on
    # design Brian hasn't ruled on). No periodic freshness SLA to monitor until
    # a consumer exists, so grandfathered out of ARTIFACT_REGISTRY.yaml (see
    # alpha-engine-config private-docs/ARTIFACT_REGISTRY.yaml grandfathered_paths)
    # rather than registered with a speculative cadence/SLA.
    #
    # 4th PUT site (config#934): data/sub_sector_etf_map.json +
    # reference/price_cache/sub_sector_etf_map.json — ticker → sub-sector
    # benchmark ETF (defaulting to the sector ETF), consumed by
    # feature_engineer's sub_sector_vs_benchmark_* features. Same dual-path
    # loop as the two maps above (1 new put_object call site, textually). The
    # two new S3 paths still need an ARTIFACT_REGISTRY.yaml grandfather —
    # companion config PR, same as config#2020 did for sub_industry_map.
    "collectors/constituents.py": 4,
    # alpha-engine-config-I11296 — NDX (Nasdaq-100) membership + per-
    # constituent weight, sibling artifact to constituents.py (not folded
    # into it — see collectors/nasdaq100.py module docstring). One PUT
    # call site, looped over two keys: market_data/index_constituents/
    # NDX.json (the I11297-consumer "latest" path) and market_data/
    # weekly/{date}/NDX.json (dated PIT snapshot). Registered 2026-10-02 as
    # ARTIFACT_REGISTRY rows ndx_constituents_latest / ndx_constituents_dated,
    # DECLARED OFF until alpha-engine-config-I11306 schedules the producer
    # (alpha-engine-config-I11282).
    "collectors/nasdaq100.py": 1,
    # crypto/holdings.json — Metron crypto-page wallet balances (metron-ops#111). The
    # ARTIFACT_REGISTRY freshness row is DEFERRED until the producer is live (IAM + timer
    # installed) per "never register a freshness entry ahead of its producer" — registering
    # now would report a false state=missing. Tracked in metron-ops#111.
    "collectors/crypto_balances.py": 1,
    # alpha-engine-config-I11297 — per-constituent index contribution
    # decomposition, ONE put_object site writing two keys in a loop
    # (market_data/index_contributions/{index}/{date}.json and
    # .../latest.json, for index in SPX/NDX). Consumer is Metron
    # (metron-ops-I346), which reads latest.json to explain the
    # holdings-vs-benchmark return gap by name.
    #
    # Registered 2026-10-02 as ARTIFACT_REGISTRY rows index_contributions_dated
    # / index_contributions_latest (template segment `*` for {index}), DECLARED
    # OFF until alpha-engine-config-I11306 schedules the producer. That keeps the
    # point of the original deferral, which was no false state=missing every cycle
    # for a producer nothing runs (alpha-engine-config-I11282).
    "collectors/index_contributions.py": 1,
    # alpha-engine-config-I10791 (plan P-25) — the daily panel publisher's ONE
    # put_object site (`_s3_io.put`), writing data_collection/panel/{trading_day}/
    # panel.parquet, manifest.json and parity.json. The ARTIFACT_REGISTRY rows are
    # DEFERRED until the producer is scheduled (D51, lifecycle pending), per "never
    # register a freshness entry ahead of its producer"; until then
    # data.D51.artifact_registry reads red at phase 3, which is the honest state.
    "builders/daily_panel.py": 1,
    # alpha-engine-config-I10783 (data-collector plan P-16) —
    # write_vendor_divergence_metric's one PUT site:
    # data_collection/metrics/vendor_divergence/{trading_day}.json, written by
    # collectors/daily_closes.py::collect() whenever the polygon_only
    # (morning-enrich) run has both vendors' closes for the day in hand.
    # Needs an ARTIFACT_REGISTRY.yaml grandfathered_paths entry for the
    # data_collection/metrics/vendor_divergence/ prefix (per-date readings,
    # same shape as the data_collection/gates/ prefix above) — companion
    # config PR, filed by the parent session per I10783.
    "collectors/cross_source_observer.py": 1,
    "collectors/daily_closes.py": 1,
    "collectors/daily_closes_fred_repair.py": 1,
    # alpha-engine-config-I10733 / -I10750 — EDGAR filing-date point-in-time
    # fundamentals, one PUT call site (the module's `_S3Store.put_bytes`
    # wrapper), reused for every key it writes: `sessions/{date}.parquet`,
    # `facts/{run_date}/{run_id}.parquet`, `runs/{run_date}/{run_id}.json`,
    # and (I10750) the fixed-key `runs/latest.json` freshness sentinel —
    # `run_id` is a non-derivable per-run segment the freshness monitor's
    # `{date}`/`{trading_day}`/`{cycle_label}`-only templating cannot
    # resolve, and the registry's `*` producer-chosen-segment support
    # (config-I10200) forbids the wildcard occupying the LAST path segment,
    # which `{run_id}.json` would be here — same treatment as
    # `price_cache_freshness_sentinel` above. The daily cadence only exists
    # once edgar-pit-fundamentals-daily is scheduled, so the
    # `edgar_pit_fundamentals_runs_latest` ARTIFACT_REGISTRY row (watching
    # `runs/latest.json`) rides that change (alpha-engine-config-I10750);
    # registering a daily artifact before anything schedules it would page
    # on absence.
    "collectors/edgar_pit_fundamentals.py": 1,
    # data-collector plan P-05 / alpha-engine-config-I10748 — the in-region
    # ArcticDB probe, one PUT site (`write_probe_record`) writing
    # `data_collection/probes/arctic/{trading_day}.json`. This IS a
    # freshness-relevant artifact (the data_gate red board's sole ArcticDB
    # evidence source, plan §4.1) — registering it in
    # ARTIFACT_REGISTRY.yaml is P-09's reconciliation pass, alongside the
    # rest of the plan's new probe/ladder rows, once the schedule that
    # writes it is actually enabled (mirrors the edgar-pit-fundamentals
    # daily-cadence note above: registering before anything schedules the
    # write would page on absence).
    "collectors/arctic_probe.py": 1,
    "collectors/fred_history.py": 1,
    "collectors/fundamentals.py": 1,
    "collectors/historical_constituents.py": 1,  # market_data/historical_constituents.json — PIT S&P 500 membership (#657, G12)
    "collectors/macro.py": 3,  # weekly/<date>/macro.json + macro_history.parquet + macro_release_calendar.parquet
    "collectors/metron_market_data.py": 1,  # one _write_json site → market_data/eod_closes/* + market_data/fx/*
    "collectors/prices.py": 1,
    "collectors/short_interest.py": 1,
    "collectors/universe_classification.py": 1,  # market_data/universe_classification/{date,latest}.json — sector/country/industry for the ~900 universe board
    # alpha-engine-config-I10202: the research.db PUT sites MOVED out of these
    # two collectors into collectors/research_db_upload.py, which writes the
    # pointer AND the dated backup in one call. They are pinned at 0 by absence
    # — the entries are gone rather than set to zero — and the guard test
    # `test_no_collector_writes_the_pointer_without_the_backup` in
    # tests/test_research_db_dated_backup.py is what keeps them from coming
    # back: a direct `upload_file(db_path, bucket, "research.db")` in either
    # file would write the pointer while leaving the dated series unwritten,
    # which is the 59-day outage this arc fixed.
    "collectors/research_db_upload.py": 2,  # research.db + backups/research_{date}.db — the pointer is registered as research_db_backup and the dated series as research_db_dated_backup in ARTIFACT_REGISTRY.yaml (alpha-engine-config-I10202)
    # corporate_actions/actions/{action_id}.json + applied/{store}/{action_id}.json —
    # EVENT-DRIVEN corporate-action provenance records (config#1431), written only
    # when a split is detected/applied. NOT a periodic freshness-SLA artifact: there
    # is no cadence to monitor and the absence of a split is not an incident, so this
    # is grandfathered out of ARTIFACT_REGISTRY.yaml (no freshness row) per "never
    # register a freshness entry ahead of/without a periodic producer".
    "corporate_actions/registry.py": 1,
    # corporate_actions.sync (PR4, config#1433) rewrites the EXISTING
    # staging/daily_closes/{date}.parquet archive IN PLACE (split restatement) —
    # it produces no NEW artifact (that prefix already has its freshness SLA via
    # the daily_closes collector), so no new ARTIFACT_REGISTRY row is required;
    # this single PUT site is the in-place archive write-back.
    "corporate_actions/__init__.py": 1,
    "data/cache.py": 1,
    "data/derived/analyst_revisions.py": 2,
    "data/derived/news_aggregates.py": 2,
    "data/derived/news_articles.py": 2,  # raw-article parquet + latest.json sidecar
    "data/derived/news_digest.py": 2,  # podcast digest: {run_id}.json + latest.json
    "data/snapshotter/analyst_daily.py": 2,
    "features/compute.py": 1,
    "features/registry.py": 1,
    # features/metron_supplemental/{date}/sectors.json sidecar (metron-ops#177) —
    # the module's parquet writes reuse features/writer.py's existing PUT site
    # (already pinned above); this is the ONE new site, the sectors sidecar.
    # Covered by the already-grandfathered "features/" path_prefix in
    # ARTIFACT_REGISTRY.yaml (per-feature parquet artifacts, ArcticDB migration
    # retired the S3 mirror) — no new registry row needed.
    "features/metron_supplemental.py": 1,
    # D50 settled rebuild of features/{D-1} (alpha-engine-config-I12023): the
    # group parquets plus the settlement.json marker. Both land under the
    # grandfathered "features/" path_prefix, so no new registry row is needed.
    "features/settled_regrade.py": 2,
    "features/writer.py": 1,
    "preflight.py": 1,
    "rag/pipelines/emit_manifest.py": 2,
    "rag/pipelines/filing_change_detection.py": 2,
    "rag/pipelines/ingest_form4.py": 2,
    # config#1727: _write_module_health delegates to nousergon_lib.health (1 fewer
    # local put_object); health/{module}.json still written via lib.
    # alpha-engine-config-I2428: SEC quarterly Form 13F bulk data pipeline.
    # Writes inst_ownership/{quarter}/result.parquet (artifact_key),
    # inst_ownership/{quarter}/latest.parquet (per-quarter mirror),
    # data/inst_ownership/latest.json (sidecar), and
    # data/crosswalks/cusip_to_ticker.json (CUSIP→ticker cache).
    # ARTIFACT_REGISTRY.yaml row: thinktank_inst_ownership.
    "data/derived/inst_ownership.py": 4,
    # alpha-engine-config-I12798 (C11): the console performance tracker. ONE
    # put_object site in publish(), looped over ops/perf/dated/{as_of}.json then
    # ops/perf/latest.json. ARTIFACT_REGISTRY.yaml row: ops_perf_latest (the
    # dated copies are not probed).
    "data/derived/perf_tracker.py": 1,
    # 5 -> 6 on alpha-engine-config#2672 (2026-07-16, Brian-ratified binding
    # design): _data_quality/pending_upgrades.json — the durable
    # desired-state ledger so a fallback-quality (yfinance-basis) universe
    # day can't age out unhealed past the sliding-window detectors' lookback.
    # A single small JSON object touched at most twice/day (mark on EOD
    # yfinance write, clear on morning polygon-corrected write / gap-heal
    # success) — control-plane reconciliation state, not a periodic
    # freshness-SLA data artifact consumers read on a cadence (its absence
    # is self-evident via the sliding-window detectors that union it, not via
    # a freshness-monitor staleness check). Grandfathered out of
    # ARTIFACT_REGISTRY.yaml for that reason, mirroring the
    # corporate_actions/registry.py and sub_industry_map.json precedents
    # above — pinned here only to force this operator review of the new PUT
    # site.
    # 6 -> 7 on alpha-engine-config-I2717 (2026-07-16): the new standalone
    # --daily-heal entrypoint (_run_daily_heal) writes a heal-summary artifact
    # to data/heal/daily/{run_date}.json — the artifact the freshness-monitor
    # plane watches per the I2722 health-plane ruling (extend the existing
    # Lambda watch plane, no new bundled health SF). FOLLOW-UP tracked as
    # alpha-engine-config-I2749 (cross-repo, private): register
    # data/heal/daily/{run_date}.json in alpha-engine-config/private-docs/
    # ARTIFACT_REGISTRY.yaml.
    "weekly_collector.py": 8,
    # scripts/weekly_sf_recovery_metric.py (alpha-engine-config#6686):
    # _sf_completion/ne-weekly-freshness-pipeline/{run_date}-recovery.json —
    # the operator-actions-to-recover metric (weekly-sf-policy.md §2.5),
    # written alongside the SF's own WriteCompletionMarker artifact at the
    # same prefix. FOLLOW-UP (tracked, not yet done in this PR — cross-repo,
    # private): register this key in alpha-engine-config/private-docs/
    # ARTIFACT_REGISTRY.yaml and point a console descriptor at it (per
    # policy-observability: modules log their metrics, the console points
    # at the source — Brian ruling 2026-08-03).
    "scripts/weekly_sf_recovery_metric.py": 1,
    # alpha-engine-config-I11984 — the operator-run stored-row sweep. Its one
    # PUT rewrites an existing backtest/{run_date}/run_scope.json, already
    # registered as the `weekly_run_scope` ARTIFACT_REGISTRY row (produced by
    # the weekly SF's RunScope stage). Only with --apply, conditional on the
    # ETag it read; it creates no new artifact.
    "scripts/sweep_run_scope_rows.py": 1,
    # alpha-engine-config-I12515 — the one-shot, operator-run v1 SQLite archive
    # export (--apply only). One real put_object: the provenance manifest
    # ops/v1_archive_export/manifest.json (not a published data key; no new
    # freshness SLA). The count is 2 because the S3Client Protocol's
    # `def put_object(...)` declaration carries a trailing lint-suppression comment,
    # which the protocol-declaration filter below does not strip.
    "scripts/export_v1_sqlite_to_pg.py": 2,
    # alpha-engine-config-I12359 — the operator-run PSKY phantom-split
    # restatement (red line 4, Brian runs it with --apply). Two PUTs, both only
    # with --apply: (1) rewrites an existing staging/daily_closes/{date}.parquet
    # (7-day lifecycle staging, ETag-conditional, PSKY row only), so no new
    # artifact; (2) one write-once provenance record
    # data_collection/restatements/{run_date}/{restatement_id}.json. That is an
    # audit record, not a freshness artifact: it is written once per manual
    # restatement and never on a cadence, so it needs no SLA row.
    "scripts/restate_psky_phantom_split.py": 2,
}


# Path-prefix exemptions. These directories are not part of the
# freshness-monitored production-artifact surface:
#   - tests/ ........................ test code, not production producers
#   - infrastructure/lambdas/ ....... Lambda code; tested per-Lambda
#                                     (sf-telegram-notifier and the
#                                     freshness-monitor itself emit
#                                     observational artifacts already
#                                     covered in their own tests)
#   - .claude/ ...................... worktrees + agent-managed scratch
#   - .venv/, build/ ............... local-dev only
_SCAN_EXEMPT_PREFIXES: tuple[str, ...] = (
    "tests/",
    "infrastructure/lambdas/",
    ".claude/",
    ".venv/",
    "build/",
    "scripts/_",  # operator scratch scripts
)


# ── PUT-site enumeration ────────────────────────────────────────────────────


def _enumerate_put_sites() -> dict[str, int]:
    """Return a ``{relative_path: count}`` mapping of every production
    file containing ``put_object`` or ``upload_file`` literal references.

    Uses ``git grep`` for tracked-file discipline (matches CI-time
    behavior — untracked scratch files don't pollute the count).
    """
    result = subprocess.run(
        [
            "git", "grep", "-l", "-E",
            r"(put_object|upload_file)\(",
            "--", "*.py",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    files = [
        line for line in result.stdout.splitlines()
        if line and not any(line.startswith(p) for p in _SCAN_EXEMPT_PREFIXES)
    ]

    counts: dict[str, int] = {}
    for rel in files:
        path = REPO_ROOT / rel
        text = path.read_text(encoding="utf-8", errors="ignore")
        # Count literal call-site occurrences. We use a regex for
        # ``put_object(`` and ``upload_file(`` rather than counting
        # the bare words so docstring / comment mentions don't inflate.
        matches = re.findall(r"\b(?:put_object|upload_file)\(", text)
        protocol_declarations = re.findall(
            r"^\s*def (?:put_object|upload_file)\([^\n]*\)\s*->[^:\n]+:\s*\.\.\.\s*$",
            text,
            flags=re.MULTILINE,
        )
        counts[rel] = len(matches) - len(protocol_declarations)
    return counts


# ── Tests ───────────────────────────────────────────────────────────────────


def test_every_producer_file_is_pinned() -> None:
    """Every file containing a PUT site is enumerated in
    :data:`EXPECTED_PER_FILE_PUT_COUNTS`. A new file with a PUT site
    forces the operator to (a) register the artifact in
    ``alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml`` or
    grandfather it, then (b) add the file to the pinned set."""
    actual = _enumerate_put_sites()
    unpinned = sorted(set(actual.keys()) - set(EXPECTED_PER_FILE_PUT_COUNTS.keys()))
    assert not unpinned, (
        "New producer file(s) with S3 PUT sites detected but not pinned:\n"
        + "\n".join(f"  - {f} ({actual[f]} PUT call(s))" for f in unpinned)
        + "\n\nResolution:\n"
        "  1. Register the new artifact(s) in alpha-engine-config/"
        "private-docs/ARTIFACT_REGISTRY.yaml (or add the prefix to "
        "grandfathered_paths with a one-line reason).\n"
        "  2. Add the file(s) to EXPECTED_PER_FILE_PUT_COUNTS in "
        "tests/test_artifact_registry_coverage.py with the per-file count.\n"
        "  3. Re-run this test. Plan doc: "
        "~/Development/alpha-engine-docs/private/artifact-freshness-monitor-260527.md"
    )


def test_every_pinned_file_still_exists() -> None:
    """The pinned set must stay aligned with the actual repo state.
    A file removed without updating this set is a stale pin."""
    actual = _enumerate_put_sites()
    stale = sorted(set(EXPECTED_PER_FILE_PUT_COUNTS.keys()) - set(actual.keys()))
    assert not stale, (
        "Pinned file(s) no longer have PUT sites (or no longer exist):\n"
        + "\n".join(f"  - {f}" for f in stale)
        + "\n\nResolution: remove the file from EXPECTED_PER_FILE_PUT_COUNTS. "
        "If the artifact was retired, also retire its row in "
        "alpha-engine-config/private-docs/ARTIFACT_REGISTRY.yaml."
    )


def test_pinned_counts_match_actual() -> None:
    """Per-file PUT-site counts must match the pinned values. A
    delta forces operator review: new PUT site needs registry entry;
    removed PUT site may need registry retirement."""
    actual = _enumerate_put_sites()
    deltas = []
    for path, expected_count in sorted(EXPECTED_PER_FILE_PUT_COUNTS.items()):
        actual_count = actual.get(path, 0)
        if actual_count != expected_count:
            deltas.append(f"  - {path}: expected={expected_count}, actual={actual_count}")
    assert not deltas, (
        "PUT-site count drift detected:\n"
        + "\n".join(deltas)
        + "\n\nResolution: for each delta, either (a) the PUT count changed "
        "legitimately — register the new artifact in alpha-engine-config/"
        "private-docs/ARTIFACT_REGISTRY.yaml (or grandfather), then bump "
        "the pinned count; or (b) the change was inadvertent — revert."
    )
