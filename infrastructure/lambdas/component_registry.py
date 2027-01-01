"""Component declarations, read from BOTH published registries.

Every reader in this repository of "what does the registry declare about
component X" goes through :func:`load_rows`, so the rule below has one home.

Two copies of the component registry are published to the research bucket:

* ``ops/registry/observability.d/`` — the old ops repository's copy. It stops
  being written when that repository is archived (2027-01-01).
* ``ops/registry/components/`` — the system-ops copy (its ``registry.yml``
  workflow), the one still maintained. Rows exist here that are in no other copy.

The rule:

1. Read both and merge on ``component_id``. On a repeated id the
   ``components/`` row wins, because it is the maintained copy: a component
   retired there must not still read in-service from the frozen copy.
2. If EITHER registry cannot be read (a failed listing, a failed GET, a row
   that is not a mapping with a ``component_id``, or both empty), raise
   :class:`RegistryUnreadable`. Never return a partial set: "could not read"
   must not read as "not declared". Each caller decides what that error means
   for it (``pause_reconcile`` stops as a broken detector; the freshness
   monitor falls back to grading every envelope by its clock).

Bundled into the freshness-monitor Lambda by its ``deploy.sh`` (copied next to
``index.py``) and imported by ``infrastructure/pause_reconcile.py`` from this
directory.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import Protocol, cast

import yaml

OBSERVABILITY_PREFIX = "ops/registry/observability.d/"
COMPONENTS_PREFIX = "ops/registry/components/"
#: Read in this order; a later prefix's row replaces an earlier one's.
PREFIXES = (OBSERVABILITY_PREFIX, COMPONENTS_PREFIX)

#: Concurrent GETs. boto3's default connection pool is 10.
_FETCH_WORKERS = 10

Row = dict[str, object]


class RegistryUnreadable(RuntimeError):
    """A registry could not be read in full. Never means "no declaration"."""


class _Body(Protocol):
    def read(self) -> bytes: ...


class _Paginator(Protocol):
    def paginate(self, *, Bucket: str, Prefix: str) -> Iterable[Mapping[str, object]]: ...


class S3Client(Protocol):
    """The two boto3 S3 client calls this module makes."""

    def get_paginator(self, operation_name: str, /) -> _Paginator: ...
    def get_object(self, *, Bucket: str, Key: str) -> Mapping[str, object]: ...


def _yaml_keys(s3: S3Client, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in cast(list[Mapping[str, object]], page.get("Contents") or []):
            key = str(obj["Key"])
            if key.endswith((".yaml", ".yml")):
                keys.append(key)
    return keys


def fetch_prefix(s3: S3Client, bucket: str, prefix: str) -> dict[str, bytes]:
    """key -> body for every YAML object under ``prefix``. Any failure raises."""
    try:
        keys = _yaml_keys(s3, bucket, prefix)

        def get(key: str) -> bytes:
            return cast(_Body, s3.get_object(Bucket=bucket, Key=key)["Body"]).read()

        with ThreadPoolExecutor(max_workers=_FETCH_WORKERS) as pool:
            return dict(zip(keys, pool.map(get, keys)))
    except Exception as exc:  # noqa: BLE001 — every read failure is "unreadable", never "no rows"
        raise RegistryUnreadable(
            f"could not read s3://{bucket}/{prefix} ({type(exc).__name__})"
        ) from exc


def merge(sources: Iterable[Mapping[str, str | bytes]], where: str) -> dict[str, Row]:
    """component_id -> row; a later source's row replaces an earlier one's.

    ``where`` names the sources in the error raised when they hold no row.
    """
    rows: dict[str, Row] = {}
    for blobs in sources:
        for name, text in blobs.items():
            try:
                loaded = cast(object, yaml.safe_load(text))
            # Not only YAMLError: an impossible date in a scalar raises ValueError. Its text may hold the value.
            except Exception as exc:  # noqa: BLE001 — any parse failure is "unreadable", never a row
                raise RegistryUnreadable(f"registry object {name} is not YAML ({type(exc).__name__})") from exc
            if not isinstance(loaded, dict):
                raise RegistryUnreadable(f"registry object {name} has no component_id")
            row = cast(Row, loaded)
            component_id = row.get("component_id")
            if not isinstance(component_id, str) or not component_id:
                raise RegistryUnreadable(f"registry object {name} has no component_id")
            rows[component_id] = row
    if not rows:
        raise RegistryUnreadable(
            f"the registry at {where} is empty — grading against an empty "
            "registry would read every component as undeclared"
        )
    return rows


def load_rows(s3: S3Client, bucket: str) -> dict[str, Row]:
    """Both registries merged by the rule in this module's docstring."""
    return merge((fetch_prefix(s3, bucket, prefix) for prefix in PREFIXES),
                 ", ".join(f"s3://{bucket}/{p}" for p in PREFIXES))
