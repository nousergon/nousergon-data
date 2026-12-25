#!/usr/bin/env bash
# Install/refresh the Metron intraday-quotes timer on the dashboard box (config#1023).
# Runs on merge whenever this script, its units or sync-box-venv.sh change
# (.github/workflows/deploy-daily-news-units.yml), so a merged unit edit does not
# wait for someone to remember an SSM command.
# Idempotent: re-copies units, daemon-reloads, enables + starts the timer.
set -euo pipefail

REPO_DIR="/home/ec2-user/alpha-engine-data"
UNIT_DIR="${REPO_DIR}/infrastructure/systemd"

# ── Provision the interpreter the unit names ────────────────────────────────
#
# The venv is DERIVED FROM THE UNIT FILE, never hardcoded here. Two files naming
# an interpreter independently is two places to be wrong, and the failure mode is
# silent: the installer would happily verify a venv the unit does not use. Parse
# ExecStart instead, so the thing tested is by construction the thing that runs.
PY=$(sed -n 's|^ExecStart=\([^ ]*\).*|\1|p' "${UNIT_DIR}/metron-intraday.service")
if [ -z "$PY" ]; then
    echo "FATAL: could not read an ExecStart interpreter from ${UNIT_DIR}/metron-intraday.service" >&2
    exit 1
fi
VENV_DIR="${PY%/bin/python}"

# ── Provision and PROVE the venv BEFORE enabling the timer ───────────────────
#
# One mechanism, shared with the unit's own ExecStartPre: sync-box-venv.sh
# installs the `box` extra from this checkout's pyproject.toml into the venv the
# unit names, then imports the collector's whole closure, and exits non-zero if
# it cannot. It runs here, before `enable --now`, because enabling a unit is a
# claim that it works: on 2026-07-29 an installer that skipped this check shipped
# a timer that fired for hours with zero successful runs (pandas and yfinance
# missing, every fetch helper returning {} while the run reported success). And
# it runs again before every tick, because the box's puller advances the code on
# every merge and the dependencies have to move with it (nousergon/strategy#255).
if ! sudo -u ec2-user bash "${REPO_DIR}/infrastructure/sync-box-venv.sh" "$VENV_DIR" collectors.metron_market_data; then
    echo "FATAL: ${PY} cannot import the collector's required modules after" >&2
    echo "installing the box extra into ${VENV_DIR}. Refusing to enable a timer" >&2
    echo "whose job provably cannot produce output." >&2
    exit 1
fi
echo "preflight ok: ${PY} ($("$PY" -V 2>&1)) can import collectors.metron_market_data"

cp "${UNIT_DIR}/metron-intraday.service" /etc/systemd/system/metron-intraday.service
cp "${UNIT_DIR}/metron-intraday.timer" /etc/systemd/system/metron-intraday.timer
systemctl daemon-reload
systemctl enable --now metron-intraday.timer
systemctl list-timers metron-intraday.timer --no-pager
echo "metron-intraday.timer installed and started"

# Installed-vs-repo drift probe (config#2352) — same install call also
# provisions the daily self-check so a future on-box unit edit (bypassing
# this script) pages within a day. Idempotent, same pattern as above.
cp "${UNIT_DIR}/systemd-unit-drift-check.service" /etc/systemd/system/systemd-unit-drift-check.service
cp "${UNIT_DIR}/systemd-unit-drift-check.timer" /etc/systemd/system/systemd-unit-drift-check.timer
systemctl daemon-reload
systemctl enable --now systemd-unit-drift-check.timer
echo "systemd-unit-drift-check.timer installed and started"
