"""Tests for the one-shot v1 SQLite -> Postgres export script.

The script is exercised against a real (temporary) SQLite database and a fake
S3 client / fake Postgres connection, so nothing here touches AWS or Neon.
"""

from __future__ import annotations

import datetime as _dt
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "export_v1_sqlite_to_pg.py"


def _load() -> Any:
    name = "export_v1_sqlite_to_pg"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


export = _load()


# --------------------------------------------------------------------------
# Fake S3
# --------------------------------------------------------------------------


class FakeS3:
    def __init__(self, objects: Mapping[str, bytes], etag: str = "etag-1") -> None:
        self.objects = dict(objects)
        self.etag = etag
        self.puts: list[dict[str, Any]] = []
        self.downloads: list[tuple[str, str]] = []

    def list_objects_v2(self, **kwargs: Any) -> Mapping[str, Any]:
        prefix = str(kwargs.get("Prefix", ""))
        contents = [
            {"Key": key, "Size": len(body), "ETag": f'"{self.etag}"'}
            for key, body in sorted(self.objects.items())
            if key.startswith(prefix)
        ]
        return {"Contents": contents, "IsTruncated": False}

    def head_object(self, **kwargs: Any) -> Mapping[str, Any]:
        return {"ETag": f'"{self.etag}"'}

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        self.downloads.append((bucket, key))
        Path(filename).write_bytes(self.objects[key])

    def put_object(self, **kwargs: Any) -> Mapping[str, Any]:
        self.puts.append(dict(kwargs))
        return {"ETag": '"manifest"'}


# --------------------------------------------------------------------------
# Sources
# --------------------------------------------------------------------------


def _write_trades_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE trades ("
            "id INTEGER PRIMARY KEY, ticker TEXT NOT NULL, qty REAL, "
            "notional NUMERIC, payload BLOB)"
        )
        conn.executemany(
            "INSERT INTO trades VALUES (?, ?, ?, ?, ?)",
            [
                (1, "AAPL", 1.5, 123.4567890123456789, b"\x00\x01"),
                (2, "MSFT", 2.0, 10.5, None),
                (3, "SPY", -3.25, 0.0, b"abc"),
            ],
        )
        conn.commit()
    finally:
        conn.close()


def _write_research_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute("CREATE TABLE notes (note_id INTEGER PRIMARY KEY, body TEXT)")
        conn.executemany(
            "INSERT INTO notes VALUES (?, ?)",
            [(1, "alpha"), (2, "beta")],
        )
        conn.execute("CREATE TABLE tags (tag TEXT)")
        conn.execute("INSERT INTO tags VALUES ('x')")
        conn.commit()
    finally:
        conn.close()


def _s3_key(date: str = "2026-11-04") -> str:
    return f"ops/v1_archive/{date}/"


@pytest.fixture()
def source_bucket() -> str:
    return "example-bucket"


@pytest.fixture()
def fake_s3(tmp_path: Path) -> FakeS3:
    trades = tmp_path / "trades.db"
    research = tmp_path / "research.db"
    _write_trades_db(trades)
    _write_research_db(research)
    return FakeS3(
        {
            _s3_key("2026-10-29") + "trades.db": b"stale",
            _s3_key("2026-11-02") + "trades.db": trades.read_bytes(),
            _s3_key("2026-11-04") + "research.db": research.read_bytes(),
        }
    )


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------


def test_find_source_objects_uses_final_objects_on_or_after_floor(
    fake_s3: FakeS3, source_bucket: str
) -> None:
    found = export.find_source_objects(fake_s3, source_bucket, "ops/v1_archive/")

    by_name = {source.name: source for source in found}
    assert set(by_name) == {"trades", "research"}
    assert by_name["trades"].key == _s3_key("2026-11-02") + "trades.db"
    assert by_name["research"].key == _s3_key("2026-11-04") + "research.db"
    assert by_name["trades"].etag == "etag-1"


def test_find_source_objects_rejects_only_pre_floor_objects() -> None:
    s3 = FakeS3({_s3_key("2026-10-29") + "trades.db": b"x"})
    with pytest.raises(LookupError):
        export.find_source_objects(s3, "b", "ops/v1_archive/", {"trades": "trades.db"})


def test_source_date_floor_is_2026_10_30() -> None:
    assert export.SOURCE_DATE_FLOOR == _dt.date(2026, 10, 30)


def test_manifest_key_is_fixed() -> None:
    bucket, key = export.manifest_key("s3://example-bucket/ops/v1_archive_export/manifest.json")
    assert bucket == "example-bucket"
    assert key == "ops/v1_archive_export/manifest.json"
    assert export.MANIFEST_KEY == "ops/v1_archive_export/manifest.json"


def test_download_records_sha256_and_size(
    tmp_path: Path, fake_s3: FakeS3, source_bucket: str
) -> None:
    import hashlib

    body = fake_s3.objects[_s3_key("2026-11-02") + "trades.db"]
    source = export.SourceObject(
        name="trades",
        bucket=source_bucket,
        key=_s3_key("2026-11-02") + "trades.db",
        etag="etag-1",
        sha256="",
        size=0,
    )

    dest = tmp_path / "download.db"
    resolved = export.download_object(fake_s3, source, str(dest))

    assert resolved.sha256 == hashlib.sha256(body).hexdigest()
    assert resolved.size == len(body)
    assert resolved.etag == "etag-1"


def test_backup_makes_a_usable_copy(tmp_path: Path) -> None:
    original = tmp_path / "trades.db"
    _write_trades_db(original)
    scratch = tmp_path / "scratch.db"

    export.backup_to_scratch(str(original), str(scratch))

    conn = sqlite3.connect(scratch)
    try:
        assert conn.execute("SELECT COUNT(*) FROM trades").fetchone()[0] == 3
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("declared", "expected"),
    [
        ("INTEGER", "bigint"),
        ("INT", "bigint"),
        ("REAL", "double precision"),
        ("TEXT", "text"),
        ("VARCHAR(64)", "text"),
        ("BLOB", "bytea"),
        ("NUMERIC", "numeric"),
        ("NUMERIC(18,6)", "numeric"),
    ],
)
def test_map_type(declared: str, expected: str) -> None:
    assert export.map_type(declared) == expected


def test_plan_describes_schemas_and_row_counts(tmp_path: Path) -> None:
    trades = tmp_path / "trades.db"
    research = tmp_path / "research.db"
    _write_trades_db(trades)
    _write_research_db(research)

    plans = export.build_plan({"trades": str(trades), "research": str(research)})
    by_target = {item.source.target: item for item in plans}

    assert set(by_target) == {"v1_trades_trades", "v1_research_notes", "v1_research_tags"}

    trades_table = by_target["v1_trades_trades"].source
    assert trades_table.row_count == 3
    assert trades_table.primary_key == ("id",)
    assert dict((name, pg) for name, pg, _ in trades_table.columns) == {
        "id": "bigint",
        "ticker": "text",
        "qty": "double precision",
        "notional": "numeric",
        "payload": "bytea",
    }
    ddl = trades_table.create_sql()
    assert ddl.startswith('CREATE TABLE "v1_archive"."v1_trades_trades"')
    assert 'PRIMARY KEY ("id")' in ddl
    # No other constraints: only the primary key, no NOT NULL / UNIQUE.
    assert ddl.count("NOT NULL") == 0
    assert "UNIQUE" not in ddl
    assert "FOREIGN KEY" not in ddl
    assert "DEFAULT" not in ddl

    assert by_target["v1_research_notes"].source.row_count == 2
    # A table with no primary key gets none.
    assert by_target["v1_research_tags"].source.primary_key == ()


class FakeCopy:
    def __init__(self, sink: list[tuple[Any, ...]]) -> None:
        self.sink = sink

    def __enter__(self) -> "FakeCopy":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def write_row(self, row: Sequence[Any]) -> None:
        self.sink.append(tuple(row))


class FakeCursor:
    def __init__(self, conn: "FakePg") -> None:
        self.conn = conn
        self.closed = False

    def copy(self, statement: str) -> FakeCopy:
        self.conn.statements.append(statement)
        self.conn.copied.setdefault(statement, [])
        return FakeCopy(self.conn.copied[statement])

    def close(self) -> None:
        self.closed = True


class FakePg:
    """Minimal fake psycopg connection recording every statement."""

    def __init__(self, counts: Mapping[str, int] | None = None) -> None:
        self.counts = dict(counts or {})
        self.statements: list[str] = []
        self.copied: dict[str, list[tuple[Any, ...]]] = {}
        self.commits = 0
        self.autocommit_value: bool | None = None

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def autocommit(self, value: bool) -> None:
        self.autocommit_value = value

    def execute(self, statement: str, params: Sequence[Any] | None = None) -> "FakePg":
        self.statements.append(statement)
        if statement == "COMMIT":
            self.commits += 1
        return self

    def fetchone(self) -> Sequence[Any] | None:  # pragma: no cover - helper only
        return (0,)

    def close(self) -> None:
        return None


def _plans(tmp_path: Path) -> dict[str, Any]:
    trades = tmp_path / "trades.db"
    _write_trades_db(trades)
    plans = export.build_plan({"trades": str(trades)})
    return {item.source.target: item for item in plans}


def _rows(tmp_path: Path) -> Callable[[], Iterable[Sequence[Any]]]:
    conn = sqlite3.connect(tmp_path / "trades.db")
    conn.execute("PRAGMA query_only=ON")

    def iterator() -> Iterable[Sequence[Any]]:
        return conn.execute("SELECT * FROM trades").fetchall()

    return iterator


def test_load_table_creates_and_grants_select_only(tmp_path: Path) -> None:
    plan = _plans(tmp_path)["v1_trades_trades"]
    conn = FakePg()

    status = export.load_table(conn, plan, "v1_readonly", _rows(tmp_path))

    assert status == "loaded"
    assert conn.commits == 1
    assert any(s.startswith("BEGIN") for s in conn.statements)
    assert any(s.startswith("DROP TABLE IF EXISTS") for s in conn.statements)
    assert any(s.startswith('CREATE TABLE "v1_archive"."v1_trades_trades"') for s in conn.statements)
    copy_statements = [s for s in conn.copied if s.startswith("COPY")]
    assert copy_statements == ['COPY "v1_archive"."v1_trades_trades" FROM STDIN']
    assert len(conn.copied[copy_statements[0]]) == 3
    # BLOBs are converted to bytes for the driver.
    assert isinstance(conn.copied[copy_statements[0]][0][-1], bytes)

    grant_index = conn.statements.index(
        'GRANT SELECT ON "v1_archive"."v1_trades_trades" TO "v1_readonly"'
    )
    assert grant_index > conn.statements.index("COMMIT")
    revokes = [s for s in conn.statements[grant_index:] if s.startswith("REVOKE")]
    assert revokes, "write privileges must be revoked"
    for statement in revokes:
        assert statement.endswith('"v1_readonly"') or statement.endswith("PUBLIC")
        assert "INSERT" in statement
        assert "UPDATE" in statement
        assert "DELETE" in statement
        # SELECT is never revoked.
        assert "SELECT" not in statement
    assert not any("INSERT" in s and s.startswith("GRANT") for s in conn.statements)


def test_load_table_refuses_row_count_mismatch(tmp_path: Path) -> None:
    plan = _plans(tmp_path)["v1_trades_trades"]
    plan.target_rows = 2
    conn = FakePg()
    called = False

    def rows() -> Iterable[Sequence[Any]]:
        nonlocal called
        called = True
        return []

    status = export.load_table(conn, plan, "v1_readonly", rows)

    assert status == "refused"
    assert called is False
    assert "COMMIT" not in conn.statements
    assert not any(s.startswith("DROP TABLE") for s in conn.statements)
    assert not any(s.startswith("CREATE TABLE") for s in conn.statements)
    assert not any(s.startswith("GRANT") for s in conn.statements)


def test_load_table_leaves_matching_target_unchanged(tmp_path: Path) -> None:
    plan = _plans(tmp_path)["v1_trades_trades"]
    plan.target_rows = 3
    conn = FakePg()
    called = False

    def rows() -> Iterable[Sequence[Any]]:
        nonlocal called
        called = True
        return []

    status = export.load_table(conn, plan, "v1_readonly", rows)

    assert status == "unchanged"
    assert called is False
    assert "COMMIT" not in conn.statements
    assert not any(s.startswith("DROP TABLE") for s in conn.statements)
    assert not any(s.startswith("CREATE TABLE") for s in conn.statements)
    assert not conn.copied
    # Read access is still (re)asserted.
    assert 'GRANT SELECT ON "v1_archive"."v1_trades_trades" TO "v1_readonly"' in conn.statements


def test_apply_refuses_on_mismatch_and_rolls_back_failure(tmp_path: Path) -> None:
    plan = _plans(tmp_path)["v1_trades_trades"]
    conn = FakePg()

    def boom() -> Iterable[Sequence[Any]]:
        raise RuntimeError("copy failed")

    with pytest.raises(RuntimeError):
        export.load_table(conn, plan, "v1_readonly", boom)

    assert "ROLLBACK" in conn.statements
    assert "COMMIT" not in conn.statements
    assert not any(s.startswith("GRANT") for s in conn.statements)


def test_render_plan_shows_keys_schemas_and_counts(
    tmp_path: Path, fake_s3: FakeS3
) -> None:
    trades = tmp_path / "trades.db"
    _write_trades_db(trades)
    source = export.SourceObject(
        name="trades",
        bucket="example-bucket",
        key=_s3_key("2026-11-02") + "trades.db",
        etag="etag-1",
        sha256="deadbeef",
        size=42,
    )
    plan = export.ExportPlan(
        sources=[source],
        tables=export.build_plan({"trades": str(trades)}),
    )
    rendered = export.render_plan(plan)

    assert source.uri in rendered
    assert "etag-1" in rendered
    assert "deadbeef" in rendered
    assert "v1_archive.v1_trades_trades" in rendered
    assert "rows: source=3" in rendered
    assert "id bigint" in rendered
    assert "payload bytea" in rendered
    assert "primary key: id" in rendered


def test_manifest_includes_metadata_counts_and_timestamp(tmp_path: Path) -> None:
    trades = tmp_path / "trades.db"
    _write_trades_db(trades)
    source = export.SourceObject(
        name="trades",
        bucket="example-bucket",
        key=_s3_key("2026-11-02") + "trades.db",
        etag="etag-1",
        sha256="deadbeef",
        size=42,
    )
    plan = export.build_plan({"trades": str(trades)})
    plan[0].target_rows = 3
    plan[0].status = "unchanged"

    manifest = export.build_manifest([source], plan, "2026-11-05T00:00:00Z")

    assert manifest["generated_utc"] == "2026-11-05T00:00:00Z"
    assert manifest["sources"] == [
        {
            "name": "trades",
            "s3_uri": source.uri,
            "etag": "etag-1",
            "sha256": "deadbeef",
            "size_bytes": 42,
        }
    ]
    table = manifest["tables"][0]
    assert table["table"] == "v1_trades_trades"
    assert table["source_rows"] == 3
    assert table["target_rows"] == 3
    assert table["status"] == "unchanged"


def test_write_manifest_uploads_to_requested_location(tmp_path: Path) -> None:
    s3 = FakeS3({})
    uri = export.write_manifest(
        {"generated_utc": "2026-11-05T00:00:00Z"},
        "s3://example-bucket/ops/v1_archive_export/manifest.json",
        s3,
    )

    assert uri == "s3://example-bucket/ops/v1_archive_export/manifest.json"
    assert len(s3.puts) == 1
    put = s3.puts[0]
    assert put["Bucket"] == "example-bucket"
    assert put["Key"] == "ops/v1_archive_export/manifest.json"
    body = json.loads(put["Body"])
    assert body["generated_utc"] == "2026-11-05T00:00:00Z"


def test_dry_run_by_default_performs_no_postgres_writes(
    fake_s3: FakeS3, capsys: pytest.CaptureFixture[str]
) -> None:
    def explode(dsn: str) -> object:  # pragma: no cover - must not be called
        raise AssertionError("dry run must not connect to Postgres")

    original = export._pg_connect
    export._pg_connect = explode  # type: ignore[assignment]
    try:
        code = export.main([], s3=fake_s3)
    finally:
        export._pg_connect = original  # type: ignore[assignment]

    out = capsys.readouterr().out
    assert code == 0
    assert "dry run" in out
    assert "v1_archive.v1_trades_trades" in out
    assert "rows: source=3" in out
    assert _s3_key("2026-11-02") + "trades.db" in out
    # The manifest is still generated.
    assert len(fake_s3.puts) == 1
    assert json.loads(fake_s3.puts[0]["Body"])["generated_utc"]


def test_dry_run_can_skip_the_manifest(
    fake_s3: FakeS3, capsys: pytest.CaptureFixture[str]
) -> None:
    code = export.main(["--no-manifest"], s3=fake_s3)
    assert code == 0
    assert not fake_s3.puts
    assert "dry run" in capsys.readouterr().out


def test_apply_requires_database_url(
    fake_s3: FakeS3, capsys: pytest.CaptureFixture[str]
) -> None:
    code = export.main(["--apply"], s3=fake_s3)
    assert code == 2
    assert "--database-url" in capsys.readouterr().err


def test_apply_two_tables_two_transactions(tmp_path: Path) -> None:
    trades = tmp_path / "trades.db"
    research = tmp_path / "research.db"
    _write_trades_db(trades)
    _write_research_db(research)
    plans = export.build_plan({"trades": str(trades), "research": str(research)})
    conn = FakePg()

    for plan in plans:
        export.load_table(
            conn, plan, "v1_readonly", export._source_rows(str(trades), plan.source)
            if plan.source.db == "trades"
            else export._source_rows(str(research), plan.source)
        )

    assert conn.commits == len(plans)
    assert conn.statements.count("BEGIN") == len(plans)


def test_source_rows_reads_rewinds_and_converts_blobs(tmp_path: Path) -> None:
    trades = tmp_path / "trades.db"
    _write_trades_db(trades)
    table = export.build_plan({"trades": str(trades)})[0].source
    rows = export._source_rows(str(trades), table)

    first = list(rows())
    second = list(rows())

    assert first == second
    assert len(first) == 3
    assert isinstance(first[0][-1], bytes)
