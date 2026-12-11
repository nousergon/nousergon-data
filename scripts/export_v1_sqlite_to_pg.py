"""One-shot export of the v1 SQLite archives (`trades.db`, `research.db`) into
Postgres schema `v1_archive`.

This is a *one-shot* migration helper. It is dry-run by default: it prints the
planned source keys, table schemas and row counts and performs no Postgres
writes unless invoked with ``--apply``.

Source objects
--------------
The final v1 SQLite files are read from S3 and are dated on or after
``SOURCE_DATE_FLOOR``. Each object is downloaded, then copied into a local
scratch file with SQLite ``Connection.backup`` so every read is of a consistent
snapshot with a checked journal. The ETag and a sha256 of the downloaded bytes
are recorded per source and reported in the generated manifest.

Table mapping
-------------
Every source SQLite table ``T`` becomes ``v1_archive.v1_<db>_<T>`` with

    INTEGER -> bigint          REAL   -> double precision
    TEXT    -> text            BLOB   -> bytea
    NUMERIC -> numeric

The source primary key is preserved; no other constraints are added.

Apply semantics
---------------
With ``--apply`` each table load runs in its own transaction. An existing target
with a different row count is refused (nothing is written for it), while a
target with a matching row count is left unchanged. After each table is loaded
or confirmed as matching, the table's read role has ``SELECT`` only and every
write privilege is revoked.

The manifest is uploaded to ``--manifest-s3-uri`` (default: the object key
``ops/v1_archive_export/manifest.json`` under the source bucket). No bucket name
is hard-coded; it comes from ``--bucket``/``V1_ARCHIVE_BUCKET``.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import sqlite3
import sys
import tempfile
import urllib.parse
from dataclasses import dataclass, field
from typing import Callable, Iterable, Mapping, Protocol, Sequence, cast

__all__ = [
    "SOURCE_DATE_FLOOR",
    "MANIFEST_KEY",
    "DEFAULT_SOURCES",
    "TARGET_SCHEMA",
    "TYPE_MAP",
    "WRITE_PRIVILEGES",
    "Json",
    "SourceObject",
    "SourceTable",
    "TablePlan",
    "ExportPlan",
    "S3Client",
    "PgConnection",
    "find_source_objects",
    "download_object",
    "backup_to_scratch",
    "list_tables",
    "describe_table",
    "map_type",
    "quote_ident",
    "qualify",
    "plan_table",
    "build_plan",
    "manifest_key",
    "render_plan",
    "load_table",
    "grant_read_only",
    "ensure_read_role",
    "build_manifest",
    "write_manifest",
    "main",
]

#: A JSON-compatible value (enough for the manifest we build by hand).
Json = str | int | float | bool | None | list["Json"] | dict[str, "Json"]

#: A row yielded to ``COPY``: anything the driver accepts as a cell.
Cell = object

#: Only S3 objects dated on or after this day count as the final v1 archives.
SOURCE_DATE_FLOOR = _dt.date(2026, 10, 30)

#: Default manifest object key, joined onto the source bucket.
MANIFEST_KEY = "ops/v1_archive_export/manifest.json"

#: Target schema in the Neon prod branch database.
TARGET_SCHEMA = "v1_archive"

#: Logical source name -> S3 object basename.
DEFAULT_SOURCES: Mapping[str, str] = {
    "trades": "trades.db",
    "research": "research.db",
}

#: SQLite declared type (upper-cased) -> Postgres type.
TYPE_MAP: Mapping[str, str] = {
    "INTEGER": "bigint",
    "INT": "bigint",
    "BIGINT": "bigint",
    "REAL": "double precision",
    "FLOAT": "double precision",
    "DOUBLE": "double precision",
    "TEXT": "text",
    "VARCHAR": "text",
    "CHAR": "text",
    "BLOB": "bytea",
    "NUMERIC": "numeric",
    "DECIMAL": "numeric",
}

#: Tokens used for SQLite's documented type-affinity fallback.
_AFFINITY_TOKENS: tuple[tuple[str, str], ...] = (
    ("INT", "INTEGER"),
    ("CHAR", "TEXT"),
    ("CLOB", "TEXT"),
    ("TEXT", "TEXT"),
    ("BLOB", "BLOB"),
    ("REAL", "REAL"),
    ("FLOA", "REAL"),
    ("DOUB", "REAL"),
    ("NUM", "NUMERIC"),
    ("DEC", "NUMERIC"),
)

#: Privileges revoked from the read role after every load.
WRITE_PRIVILEGES = "INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER"


class S3Client(Protocol):
    """The slice of the boto3 S3 client this script needs."""

    def list_objects_v2(self, **kwargs: object) -> Mapping[str, object]: ...

    def head_object(self, **kwargs: object) -> Mapping[str, object]: ...

    def download_file(self, bucket: str, key: str, filename: str) -> None: ...

    def put_object(self, **kwargs: object) -> Mapping[str, object]: ...


class PgCursor(Protocol):
    """The psycopg cursor surface used here."""

    def copy(self, statement: str) -> "PgCopy": ...

    def close(self) -> None: ...


class PgCopy(Protocol):
    """The psycopg ``COPY ... FROM STDIN`` context manager."""

    def __enter__(self) -> "PgCopy": ...

    def __exit__(self, *exc: object) -> object: ...

    def write_row(self, row: Sequence[Cell]) -> None: ...


class PgConnection(Protocol):
    """The psycopg connection surface used here (auto-commit off)."""

    def execute(self, statement: str, params: Sequence[Cell] | None = ...) -> "PgConnection": ...

    def fetchone(self) -> Sequence[Cell] | None: ...

    def cursor(self) -> PgCursor: ...

    def close(self) -> None: ...


@dataclass(frozen=True)
class SourceObject:
    """One resolved source S3 object."""

    name: str
    bucket: str
    key: str
    etag: str
    sha256: str
    size: int

    @property
    def uri(self) -> str:
        return f"s3://{self.bucket}/{self.key}"

    def as_manifest(self) -> dict[str, Json]:
        return {
            "name": self.name,
            "s3_uri": self.uri,
            "etag": self.etag,
            "sha256": self.sha256,
            "size_bytes": self.size,
        }


@dataclass(frozen=True)
class SourceTable:
    """A source SQLite table and its mapped target."""

    db: str
    name: str
    target: str
    columns: tuple[tuple[str, str, bool], ...]  # (name, pg_type, not_null)
    primary_key: tuple[str, ...]
    row_count: int

    def create_sql(self) -> str:
        """``CREATE TABLE`` with mapped types plus the source primary key only."""
        parts = [f"{quote_ident(col)} {pg_type}" for col, pg_type, _ in self.columns]
        if self.primary_key:
            pk = ", ".join(quote_ident(col) for col in self.primary_key)
            parts.append(f"PRIMARY KEY ({pk})")
        cols = ",\n    ".join(parts)
        return f"CREATE TABLE {qualify(self.target)} (\n    {cols}\n)"


@dataclass
class TablePlan:
    """A source table paired with the existing target row count (None: absent)."""

    source: SourceTable
    target_rows: int | None = None
    status: str = "planned"

    def decide(self) -> str:
        """Return ``create``, ``match`` or ``refuse``."""
        if self.target_rows is None:
            return "create"
        if self.target_rows == self.source.row_count:
            return "match"
        return "refuse"


@dataclass
class ExportPlan:
    """Everything the dry run and the manifest need."""

    sources: list[SourceObject] = field(default_factory=list)
    tables: list[TablePlan] = field(default_factory=list)
    manifest_uri: str = ""


def quote_ident(name: str) -> str:
    """Quote a Postgres identifier."""
    return '"' + name.replace('"', '""') + '"'


def quote_sqlite(name: str) -> str:
    """Quote a SQLite identifier."""
    return '"' + name.replace('"', '""') + '"'


def qualify(target: str) -> str:
    """Fully-qualified quoted table name in the target schema."""
    return f"{quote_ident(TARGET_SCHEMA)}.{quote_ident(target)}"


def map_type(declared: str | None) -> str:
    """Map a SQLite declared column type to its Postgres type."""
    if not declared:
        raise ValueError("cannot map an empty SQLite declared type")
    base = declared.strip().upper().split("(")[0].strip()
    if base in TYPE_MAP:
        return TYPE_MAP[base]
    # SQLite affinity rules for the other declared spellings we accept,
    # e.g. "INT UNSIGNED" or "DOUBLE PRECISION".
    for token, affinity in _AFFINITY_TOKENS:
        if token in base:
            return TYPE_MAP[affinity]
    raise ValueError(f"unsupported SQLite declared type: {declared!r}")


def split_s3_uri(uri: str) -> tuple[str, str]:
    """Split ``s3://bucket/key`` into ``(bucket, key)``."""
    parsed = urllib.parse.urlparse(uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"not an s3:// URI: {uri!r}")
    return parsed.netloc, parsed.path.lstrip("/")


_DATE_IN_KEY = re.compile(r"(\d{4}-\d{2}-\d{2})")


def _object_date(key: str) -> _dt.date | None:
    found = _DATE_IN_KEY.findall(key)
    if not found:
        return None
    try:
        return _dt.date.fromisoformat(found[-1])
    except ValueError:
        return None


def _matches_source(basename: str, filename: str) -> bool:
    if basename == filename:
        return True
    stem, _, suffix = filename.partition(".")
    return basename.startswith(stem) and basename.endswith(suffix)


def find_source_objects(
    s3: S3Client,
    bucket: str,
    prefix: str,
    names: Mapping[str, str] = DEFAULT_SOURCES,
    since: _dt.date = SOURCE_DATE_FLOOR,
) -> list[SourceObject]:
    """List S3 objects under ``prefix`` and pick the newest final copy per source.

    "Final" means the key carries a date on or after ``since``, either as a
    partition segment (``.../2026-10-30/trades.db``) or in the basename
    (``trades.2026-10-30.db``). Undated objects and objects dated before
    ``since`` are intermediate snapshots and are skipped.
    """
    candidates: dict[str, tuple[_dt.date, str, str, int]] = {}
    params: dict[str, object] = {"Bucket": bucket, "Prefix": prefix}
    while True:
        page = s3.list_objects_v2(**params)
        raw: object = page.get("Contents")
        contents: list[object] = []
        if isinstance(raw, list):
            contents = [entry for entry in raw]  # pyright: ignore[reportUnknownVariableType]
        for obj in contents:
            if not isinstance(obj, Mapping):
                continue
            item: Mapping[str, object] = obj  # pyright: ignore[reportUnknownVariableType]
            key = str(item.get("Key", ""))
            if not key:
                continue
            basename = key.rsplit("/", 1)[-1]
            for logical, filename in names.items():
                if not _matches_source(basename, filename):
                    continue
                stamp = _object_date(key)
                if stamp is None or stamp < since:
                    continue
                size = int(str(item.get("Size", 0)) or 0)
                etag = str(item.get("ETag", "")).strip('"')
                previous = candidates.get(logical)
                if previous is None or stamp > previous[0]:
                    candidates[logical] = (stamp, key, etag, size)
        if not page.get("IsTruncated"):
            break
        token = page.get("NextContinuationToken")
        if not token:
            break
        params["ContinuationToken"] = token

    resolved: list[SourceObject] = []
    for logical in sorted(names):
        if logical not in candidates:
            raise LookupError(
                f"no {names[logical]} object dated on or after {since.isoformat()} "
                f"under s3://{bucket}/{prefix}"
            )
        _, key, etag, size = candidates[logical]
        resolved.append(
            SourceObject(
                name=logical,
                bucket=bucket,
                key=key,
                etag=etag,
                sha256="",  # filled in after download
                size=size,
            )
        )
    return resolved


def download_object(s3: S3Client, source: SourceObject, dest: str) -> SourceObject:
    """Download ``source`` to ``dest``; return it with sha256 and size filled in."""
    s3.download_file(source.bucket, source.key, dest)
    digest = hashlib.sha256()
    size = 0
    with open(dest, "rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    etag = source.etag
    if not etag:
        head = s3.head_object(Bucket=source.bucket, Key=source.key)
        etag = str(head.get("ETag", "")).strip('"')
    return SourceObject(
        name=source.name,
        bucket=source.bucket,
        key=source.key,
        etag=etag,
        sha256=digest.hexdigest(),
        size=size,
    )


def backup_to_scratch(src_path: str, scratch_path: str) -> None:
    """Copy a SQLite file into a scratch database with ``Connection.backup``."""
    with sqlite3.connect(src_path) as source, sqlite3.connect(scratch_path) as dest:
        source.backup(dest)


def list_tables(conn: sqlite3.Connection) -> list[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' "
        "AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    return [str(row[0]) for row in rows]


def describe_table(conn: sqlite3.Connection, db: str, table: str) -> SourceTable:
    """Describe one SQLite table: mapped columns, primary key and row count."""
    columns: list[tuple[str, str, bool]] = []
    primary_key: list[tuple[int, str]] = []
    for _cid, name, declared, not_null, _default, pk in conn.execute(
        f"PRAGMA table_info({quote_sqlite(table)})"
    ).fetchall():
        columns.append((str(name), map_type(str(declared) if declared else None), bool(not_null)))
        if int(pk):
            primary_key.append((int(pk), str(name)))
    count_row = conn.execute(f"SELECT COUNT(*) FROM {quote_sqlite(table)}").fetchone()
    return SourceTable(
        db=db,
        name=table,
        target=f"v1_{db}_{table}",
        columns=tuple(columns),
        primary_key=tuple(name for _order, name in sorted(primary_key)),
        row_count=int(count_row[0]),
    )


def plan_table(source: SourceTable, target_rows: int | None) -> TablePlan:
    return TablePlan(source=source, target_rows=target_rows)


def build_plan(
    scratch: Mapping[str, str],
    target_rows: Callable[[str], int | None] | None = None,
) -> list[TablePlan]:
    """Describe every source table and, when given, each target's row count."""
    plans: list[TablePlan] = []
    for db in sorted(scratch):
        with sqlite3.connect(scratch[db]) as conn:
            for table in list_tables(conn):
                source = describe_table(conn, db, table)
                rows = target_rows(source.target) if target_rows else None
                plans.append(plan_table(source, rows))
    return plans


def manifest_key(uri: str) -> tuple[str, str]:
    """Split a manifest ``s3://`` URI into ``(bucket, key)``."""
    return split_s3_uri(uri)


def render_plan(plan: ExportPlan) -> str:
    """Human-readable dry-run report: source keys, table schemas and row counts."""
    lines: list[str] = ["v1 SQLite -> Postgres export plan (dry run, no writes)", ""]
    lines.append("Sources:")
    for source in plan.sources:
        lines.append(
            f"  {source.name}: {source.uri} "
            f"etag={source.etag or '-'} sha256={source.sha256 or '-'} "
            f"bytes={source.size}"
        )
    lines.append("")
    for item in plan.tables:
        table = item.source
        lines.append(f"Table {TARGET_SCHEMA}.{table.target} <- {table.db}:{table.name}")
        lines.append(f"  rows: source={table.row_count}")
        for col, pg_type, not_null in table.columns:
            null = " NOT NULL" if not_null else ""
            lines.append(f"    {col} {pg_type}{null}")
        if table.primary_key:
            lines.append(f"  primary key: {', '.join(table.primary_key)}")
        lines.append(f"  ddl: {table.create_sql()}")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _pg_connect(dsn: str) -> PgConnection:  # pragma: no cover - real driver only
    import psycopg  # pyright: ignore[reportMissingImports]

    conn = psycopg.connect(dsn)  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType]
    pg_conn: PgConnection = cast(PgConnection, conn)
    conn.autocommit = False
    return pg_conn


def load_table(
    conn: PgConnection,
    plan: TablePlan,
    read_role: str,
    iter_rows: Callable[[], Iterable[Sequence[Cell]]],
) -> str:
    """Load one table in its own transaction; return the resulting status.

    Returns ``loaded``, ``unchanged`` (target already had the source row count)
    or ``refused`` (target row count differs, nothing written).
    """
    decision = plan.decide()
    table = plan.source
    target = qualify(table.target)

    if decision == "refuse":
        conn.execute("ROLLBACK")
        return "refused"
    if decision == "match":
        grant_read_only(conn, table.target, read_role)
        return "unchanged"

    conn.execute("BEGIN")
    try:
        conn.execute(f"DROP TABLE IF EXISTS {target}")
        conn.execute(table.create_sql())
        cursor = conn.cursor()
        try:
            with cursor.copy(f"COPY {target} FROM STDIN") as copy:
                for row in iter_rows():
                    copy.write_row(row)
        finally:
            cursor.close()
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except Exception:  # noqa: BLE001 - best-effort rollback
            pass
        raise
    conn.execute("COMMIT")

    grant_read_only(conn, table.target, read_role)
    return "loaded"


def grant_read_only(conn: PgConnection, target: str, read_role: str) -> None:
    """Give ``read_role`` SELECT only and revoke every write privilege."""
    qualified = qualify(target)
    role = quote_ident(read_role)
    conn.execute(f"GRANT SELECT ON {qualified} TO {role}")
    conn.execute(f"REVOKE {WRITE_PRIVILEGES} ON {qualified} FROM {role}")
    conn.execute(f"REVOKE {WRITE_PRIVILEGES} ON {qualified} FROM PUBLIC")


def ensure_read_role(conn: PgConnection, read_role: str) -> None:
    """Create the read role if it does not exist yet."""
    if not read_role:
        return
    conn.execute(
        f"DO $$ BEGIN CREATE ROLE {quote_ident(read_role)} NOLOGIN; "
        f"EXCEPTION WHEN duplicate_object THEN NULL; END $$"
    )


def build_manifest(
    sources: Sequence[SourceObject],
    plans: Sequence[TablePlan],
    generated_utc: str,
) -> dict[str, Json]:
    """The manifest body: source metadata plus per-table counts and status."""
    tables: list[Json] = []
    for item in plans:
        table = item.source
        tables.append(
            {
                "schema": TARGET_SCHEMA,
                "table": table.target,
                "source_db": table.db,
                "source_table": table.name,
                "source_rows": table.row_count,
                "target_rows": item.target_rows,
                "status": item.status,
                "columns": [
                    {"name": col, "type": pg_type, "not_null": not_null}
                    for col, pg_type, not_null in table.columns
                ],
                "primary_key": list(table.primary_key),
            }
        )
    return {
        "generated_utc": generated_utc,
        "schema": TARGET_SCHEMA,
        "sources": [source.as_manifest() for source in sources],
        "tables": tables,
    }


def write_manifest(manifest: Mapping[str, Json], uri: str, s3: S3Client) -> str:
    """Upload the manifest to ``s3://bucket/key``; returns the object URI."""
    bucket, key = manifest_key(uri)
    body = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
    return uri


def _default_s3() -> S3Client:  # pragma: no cover - real boto3 only
    import boto3  # pyright: ignore[reportMissingTypeStubs]

    client: S3Client = boto3.client("s3")  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType,reportAssignmentType]
    return client


def _utc_now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "One-shot export of the final v1 SQLite archives into Postgres "
            f"schema {TARGET_SCHEMA}. Dry run unless --apply is given."
        )
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="actually load data. Without this flag nothing is written.",
    )
    parser.add_argument(
        "--bucket",
        default=os.environ.get("V1_ARCHIVE_BUCKET", ""),
        help="S3 bucket holding the v1 SQLite objects (or set V1_ARCHIVE_BUCKET).",
    )
    parser.add_argument(
        "--prefix",
        default=os.environ.get("V1_ARCHIVE_PREFIX", "ops/v1_archive/"),
        help="S3 key prefix holding the v1 SQLite objects.",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("V1_ARCHIVE_DATABASE_URL", ""),
        help="Postgres DSN for the settled Neon prod branch (required with --apply).",
    )
    parser.add_argument(
        "--read-role",
        default=os.environ.get("V1_ARCHIVE_READ_ROLE", ""),
        help="role granted SELECT only on every exported table.",
    )
    parser.add_argument(
        "--manifest-s3-uri",
        default=os.environ.get("V1_ARCHIVE_MANIFEST_URI", ""),
        help=(
            "full s3:// URI for the generated manifest "
            f"(default: s3://<source bucket>/{MANIFEST_KEY})."
        ),
    )
    parser.add_argument(
        "--no-manifest",
        action="store_true",
        help="skip uploading the manifest.",
    )
    return parser.parse_args(argv)


def _target_row_counts(conn: PgConnection) -> Callable[[str], int | None]:
    def lookup(target: str) -> int | None:
        exists = conn.execute(
            "SELECT to_regclass(%s) IS NOT NULL", (f"{TARGET_SCHEMA}.{target}",)
        ).fetchone()
        if not exists or not exists[0]:
            return None
        count = conn.execute(f"SELECT COUNT(*) FROM {qualify(target)}").fetchone()
        if count is None:
            return None
        return int(str(count[0]))

    return lookup


def _source_rows(
    db_path: str, table: SourceTable
) -> Callable[[], Iterable[Sequence[Cell]]]:
    columns = ", ".join(quote_sqlite(col) for col, _type, _null in table.columns)
    query = f"SELECT {columns} FROM {quote_sqlite(table.name)}"
    conn = sqlite3.connect(db_path)

    def iterator() -> Iterable[Sequence[Cell]]:
        for row in conn.execute(query):
            values: list[Cell] = []
            for value in row:
                if isinstance(value, memoryview):
                    values.append(value.tobytes())
                elif isinstance(value, (bytes, bytearray)):
                    values.append(bytes(value))
                else:
                    values.append(value)
            yield tuple(values)

    def rows() -> Iterable[Sequence[Cell]]:
        return iterator()

    return rows


def main(argv: Sequence[str] | None = None, s3: S3Client | None = None) -> int:
    args = _parse_args(argv)
    if not args.bucket:
        print(
            "an S3 bucket is required: pass --bucket or set V1_ARCHIVE_BUCKET",
            file=sys.stderr,
        )
        return 2
    client = s3 if s3 is not None else _default_s3()
    manifest_uri = args.manifest_s3_uri or f"s3://{args.bucket}/{MANIFEST_KEY}"

    sources = find_source_objects(client, args.bucket, args.prefix)
    plan = ExportPlan(sources=list(sources), manifest_uri=manifest_uri)

    with tempfile.TemporaryDirectory(prefix="v1-archive-") as tmp:
        scratch: dict[str, str] = {}
        resolved: list[SourceObject] = []
        for source in sources:
            download_path = os.path.join(tmp, f"{source.name}.download")
            scratch_path = os.path.join(tmp, f"{source.name}.db")
            resolved.append(download_object(client, source, download_path))
            backup_to_scratch(download_path, scratch_path)
            scratch[source.name] = scratch_path
            os.unlink(download_path)
        plan.sources = resolved

        if args.apply:
            if not args.database_url:
                print("--apply requires --database-url", file=sys.stderr)
                return 2
            conn = _pg_connect(args.database_url)
            try:
                ensure_read_role(conn, args.read_role)
                conn.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(TARGET_SCHEMA)}")
                plan.tables = build_plan(scratch, _target_row_counts(conn))
                for item in plan.tables:
                    row_source = _source_rows(scratch[item.source.db], item.source)
                    item.status = load_table(conn, item, args.read_role, row_source)
                    print(f"{item.status:>9} {TARGET_SCHEMA}.{item.source.target}")
            finally:
                conn.close()
        else:
            plan.tables = build_plan(scratch)
            for item in plan.tables:
                item.status = "planned"
            sys.stdout.write(render_plan(plan))
            sys.stdout.flush()
            print("dry run: no Postgres writes were performed (pass --apply to load)")

        manifest = build_manifest(resolved, plan.tables, _utc_now())
        if not args.no_manifest:
            print(f"manifest: {write_manifest(manifest, manifest_uri, client)}")

    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
