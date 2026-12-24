# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for SpannerPostgresBackend metadata, SQL compilation, and HashBytes hex."""

import base64
import hashlib
from types import SimpleNamespace
from unittest import mock

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.types import StructType, Type, TypeAnnotationCode, TypeCode
import ibis
import ibis.expr.datatypes as dt
import pyarrow as pa
import pytest

from data_validation import util
from data_validation.query_builder.query_builder import (
    CalculatedField,
    ComparisonField,
    QueryBuilder,
)
from data_validation import consts

# Ensure DVT's to_pyarrow() and addon operations patches are applied.
import third_party.ibis.ibis_addon.operations  # noqa: F401
from third_party.ibis.ibis_spanner_postgres import (
    SPANNER_PG_LIST_BASE_TABLES_QUERY,
    SPANNER_PG_LIST_SCHEMAS_QUERY,
    SPANNER_PG_LIST_TABLES_QUERY,
    SPANNER_PG_NOT_NULL_COLUMNS_QUERY,
    SPANNER_PG_PRIMARY_KEY_COLUMNS_QUERY,
    SpannerPostgresBackend,
    _hashbytes_columns,
)


class _FakeResult:
    def __init__(self, fields, rows, snapshot=None):
        self._fields = fields
        self._rows = rows
        self._snapshot = snapshot
        self._started = False

    def __iter__(self):
        if self._snapshot is not None:
            assert not self._snapshot.closed
        self._started = True
        for row in self._rows:
            if self._snapshot is not None:
                assert not self._snapshot.closed
            yield row

    @property
    def fields(self):
        assert self._started
        return self._fields

    @property
    def metadata(self):
        if not self._started:
            return None
        return SimpleNamespace(row_type=SimpleNamespace(fields=self._fields))


class _FakeSnapshot:
    def __init__(self, handler):
        self._handler = handler
        self.closed = False
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.closed = True

    def execute_sql(self, sql, params=None, param_types=None):
        self.calls.append((sql, params, param_types))
        return self._handler(sql, params, param_types, self)


def _connected_backend(handler=None):
    """Return a SpannerPostgresBackend connected to a mocked database handle."""
    calls = []

    def _default_handler(sql, params, ptypes, snap):
        return _FakeResult([], [], snap)

    cb = handler or _default_handler
    database = mock.MagicMock()

    def _make_snapshot():
        snap = _FakeSnapshot(cb)
        calls.append(snap)
        return snap

    database.snapshot.side_effect = _make_snapshot
    backend = SpannerPostgresBackend()
    backend.do_connect(
        "my-instance",
        "my-database",
        client=mock.MagicMock(),
        instance=mock.MagicMock(),
        database=database,
    )
    return backend, database, calls


def _field(name, code, annotation=None):
    if annotation is None:
        return StructType.Field(name=name, type_=Type(code=code))
    return StructType.Field(
        name=name, type_=Type(code=code, type_annotation=annotation)
    )


@mock.patch("third_party.ibis.ibis_cloud_spanner.native.spanner.Client")
def test_do_connect_opens_handles_when_omitted(mock_client_class):
    backend = SpannerPostgresBackend()
    backend.do_connect("my-instance", "my-database", project_id="my-project")

    mock_client_class.assert_called_once_with(
        project="my-project", credentials=None, client_options=None
    )
    assert backend.con is None
    assert backend.name == "spanner_postgres"
    assert backend.instance_id == "my-instance"
    assert backend.dataset_id == "my-database"
    assert backend.version == spanner.__version__
    assert backend.dvt_tuple_in_supported() is True


@pytest.mark.parametrize("missing", ["client", "instance", "database"])
def test_do_connect_partial_handles_raises(missing):
    handles = {
        "client": mock.MagicMock(),
        "instance": mock.MagicMock(),
        "database": mock.MagicMock(),
    }
    del handles[missing]

    with pytest.raises(ValueError, match="must be passed together or not at all"):
        SpannerPostgresBackend().do_connect("my-instance", "my-database", **handles)


def test_list_databases_excludes_system_schemas_and_filters_like():
    def handler(sql, params, ptypes, snap):
        assert sql == SPANNER_PG_LIST_SCHEMAS_QUERY
        return iter([["pso_data_validator"], ["public"]])

    backend, _, _ = _connected_backend(handler)

    assert backend.list_databases() == ["pso_data_validator", "public"]
    assert backend.list_databases(like="^pso_") == ["pso_data_validator"]
    assert "information_schema" in SPANNER_PG_LIST_SCHEMAS_QUERY
    assert "pg_catalog" in SPANNER_PG_LIST_SCHEMAS_QUERY
    assert "spanner_sys" in SPANNER_PG_LIST_SCHEMAS_QUERY


@pytest.mark.parametrize(
    ("method", "expected_query"),
    [
        ("list_tables", SPANNER_PG_LIST_TABLES_QUERY),
        ("dvt_list_tables", SPANNER_PG_LIST_BASE_TABLES_QUERY),
    ],
)
@pytest.mark.parametrize(
    ("database", "expected_schema"),
    [
        (None, "public"),
        ("pso_data_validator", "pso_data_validator"),
    ],
)
def test_list_tables_uses_pg_schema_parameter(
    method, expected_query, database, expected_schema
):
    def handler(sql, params, ptypes, snap):
        assert sql == expected_query
        assert params == {"p1": expected_schema}
        assert ptypes == {"p1": param_types.STRING}
        return iter([["dvt_core_types"], ["dvt_core_types_vw"]])

    backend, _, _ = _connected_backend(handler)

    assert getattr(backend, method)(database=database) == [
        "dvt_core_types",
        "dvt_core_types_vw",
    ]
    assert getattr(backend, method)(database=database, like=".*_vw") == [
        "dvt_core_types_vw"
    ]
    assert "table_type = 'VIEW'" in SPANNER_PG_LIST_TABLES_QUERY
    assert "VIEW" not in SPANNER_PG_LIST_BASE_TABLES_QUERY


def test_table_rejects_database():
    """A connection is scoped to one Spanner database, tables are qualified by schema."""
    backend, _, _ = _connected_backend()

    with pytest.raises(ValueError, match="qualified by schema, not database"):
        backend.table("dvt_core_types", database="other", schema="public")


def test_get_schema_returns_pg_types_and_nullability():
    fields = [
        _field("id", TypeCode.INT64),
        _field("col_num", TypeCode.NUMERIC, TypeAnnotationCode.PG_NUMERIC),
        _field("col_ts", TypeCode.TIMESTAMP),
        _field("col_bytes", TypeCode.BYTES),
    ]
    executed = []

    def handler(sql, params, ptypes, snap):
        executed.append((sql, params, ptypes))
        if sql.startswith("SELECT * FROM"):
            return _FakeResult(fields, [], snap)
        assert sql == SPANNER_PG_NOT_NULL_COLUMNS_QUERY
        return iter([["id"]])

    backend, _, _ = _connected_backend(handler)
    # Positional 2nd argument matches clients.get_ibis_table_schema().
    schema = backend.get_schema("SELECT", "pso_data_validator")

    assert executed[0][0] == 'SELECT * FROM "pso_data_validator"."SELECT" LIMIT 0'
    assert executed[1][1] == {"p1": "pso_data_validator", "p2": "SELECT"}
    assert executed[1][2] == {"p1": param_types.STRING, "p2": param_types.STRING}
    assert schema["id"] == dt.Int64(nullable=False)
    assert schema["col_num"] == dt.Decimal(nullable=True)
    assert schema["col_ts"] == dt.Timestamp(timezone="UTC", nullable=True)
    assert schema["col_bytes"] == dt.Binary(nullable=True)


def test_get_schema_defaults_to_public():
    executed = []

    def handler(sql, params, ptypes, snap):
        executed.append((sql, params))
        if sql.startswith("SELECT * FROM"):
            return _FakeResult([_field("id", TypeCode.INT64)], [], snap)
        return iter([])

    backend, _, _ = _connected_backend(handler)
    backend.get_schema("dvt_core_types")

    assert executed[0][0] == 'SELECT * FROM "public"."dvt_core_types" LIMIT 0'
    assert executed[1][1] == {"p1": "public", "p2": "dvt_core_types"}


@pytest.mark.parametrize(
    ("database", "expected_schema", "rows", "expected"),
    [
        (None, "public", [["id"]], ["id"]),
        ("pso_data_validator", "pso_data_validator", [["k1"], ["k2"]], ["k1", "k2"]),
        ("public", "public", [], []),
    ],
)
def test_list_primary_key_columns(database, expected_schema, rows, expected):
    def handler(sql, params, ptypes, snap):
        assert sql == SPANNER_PG_PRIMARY_KEY_COLUMNS_QUERY
        assert params == {"p1": expected_schema, "p2": "my_table"}
        assert ptypes == {"p1": param_types.STRING, "p2": param_types.STRING}
        return iter(rows)

    backend, _, _ = _connected_backend(handler)

    assert backend.list_primary_key_columns(database, "my_table") == expected


def test_table_compiles_with_schema_and_quoting():
    fields = [
        _field("id", TypeCode.INT64),
        _field("SELECT", TypeCode.STRING),
        _field("MixedCol", TypeCode.STRING),
    ]

    def handler(sql, params, ptypes, snap):
        if sql.startswith("SELECT * FROM"):
            return _FakeResult(fields, [], snap)
        return iter([["id"]])

    backend, _, snapshots = _connected_backend(handler)
    tbl = backend.table("SELECT", schema="pso_data_validator")
    # Compiling reuses cached schema from table() without extra RPCs.
    snapshot_count_after_table = len(snapshots)

    sql = util.ibis_table_to_sql(tbl.select(["id", "SELECT", "MixedCol"]), backend)

    assert len(snapshots) == snapshot_count_after_table
    assert 'FROM pso_data_validator."SELECT" AS t0' in sql
    assert 't0."SELECT"' in sql
    assert 't0."MixedCol"' in sql
    assert "t0.id" in sql


def test_sql_and_get_schema_using_query():
    fields = [_field("id", TypeCode.INT64), _field("label", TypeCode.STRING)]
    seen = []

    def handler(sql, params, ptypes, snap):
        seen.append(sql)
        return _FakeResult(fields, [], snap)

    backend, _, _ = _connected_backend(handler)
    tbl = backend.sql("SELECT id, label FROM public.dvt_core_types")

    assert seen == [
        "SELECT * FROM (SELECT id, label FROM public.dvt_core_types\n) AS t0 LIMIT 0"
    ]
    assert dict(tbl.schema().items()) == {"id": dt.int64, "label": dt.string}
    compiled = backend.compile(tbl.select(["id"]))
    assert "FROM (SELECT id, label FROM public.dvt_core_types\n) AS t0" in compiled


def test_sql_with_trailing_line_comment():
    """A trailing -- comment must not comment out the closing parenthesis.

    DVT strips trailing newlines from custom queries before they reach the backend.
    """
    query = "SELECT id FROM public.t -- trailing comment"
    seen = []

    def handler(sql, params, ptypes, snap):
        seen.append(sql)
        return _FakeResult([_field("id", TypeCode.INT64)], [], snap)

    backend, _, _ = _connected_backend(handler)
    tbl = backend.sql(query)

    assert seen == [f"SELECT * FROM ({query}\n) AS t0 LIMIT 0"]
    assert f"FROM ({query}\n) AS t0" in backend.compile(tbl.select(["id"]))


@pytest.mark.parametrize(
    "query",
    [
        """SELECT id, '{"a":1}'::jsonb AS j FROM public.t""",
        "SELECT id FROM public.t WHERE s = ':foo'",
        "SELECT id FROM public.t WHERE s LIKE '%:bar%'",
        r"SELECT id FROM public.t WHERE s = '\:foo'",
    ],
)
def test_sql_emits_verbatim_without_bindparam_or_escape_corruption(query):
    """Custom SQL containing :word or \\: must not be parsed as SQLAlchemy bindparams."""
    backend, _, _ = _connected_backend()
    tbl = backend.sql(query, schema={"id": "int64"})

    assert backend.compile(tbl) == query + "\n"
    compiled_subquery = backend.compile(tbl.select(["id"]))
    assert f"FROM ({query}\n) AS t0" in compiled_subquery
    assert "NULL" not in compiled_subquery


def test_raw_sql_reads_inside_snapshot():
    def handler(sql, params, ptypes, snap):
        assert sql == "SELECT 1"
        return _FakeResult([_field("x", TypeCode.INT64)], [[1]], snap)

    backend, _, snapshots = _connected_backend(handler)
    cursor = backend.raw_sql("SELECT 1")

    assert snapshots[0].closed
    assert cursor.fetchall() == [[1]]


def test_hashbytes_ast_walker_variants():
    t = ibis.table({"id": "int64", "s": "string", "b": "binary"}, name="t")

    assert _hashbytes_columns(
        t.select(t.id, t.s.hashbytes().name("hash__all")).op()
    ) == {"hash__all"}
    assert _hashbytes_columns(
        t.mutate(hash__all=t.s.hashbytes()).projection(["id", "hash__all"]).op()
    ) == {"hash__all"}
    assert _hashbytes_columns(
        t.filter(t.id > 0)
        .mutate(c=t.s.fillna("x"))
        .mutate(h=lambda x: x.c.hashbytes())
        .projection(["id", "h"])
        .limit(5)
        .op()
    ) == {"h"}
    assert _hashbytes_columns(
        t.mutate(h=t.s.hashbytes()).projection(["id", "h"]).rename({"h2": "h"}).op()
    ) == {"h2"}
    assert _hashbytes_columns(t.mutate(h=t.s.hashbytes()).op()) == {"h"}
    # Real binary columns are never treated as HashBytes.
    assert _hashbytes_columns(t.projection(["id", "b"]).op()) == set()
    # Replacing a HashBytes column name with a real binary column clears it.
    assert _hashbytes_columns(t.mutate(h=t.s.hashbytes()).mutate(h=t.b).op()) == set()


def test_to_pyarrow_hashbytes_client_side_hex_preserves_real_bytea():
    """HashBytes columns become 64-byte ASCII hex while real bytea stays raw bytes."""
    raw_digest = hashlib.sha256(b"hello").digest()
    raw_bytea = b"\xde\xad\xbe\xef"
    schema_fields = [
        _field("id", TypeCode.INT64),
        _field("s", TypeCode.STRING),
        _field("b", TypeCode.BYTES),
    ]
    result_fields = [
        _field("id", TypeCode.INT64),
        _field("b", TypeCode.BYTES),
        _field("hash__all", TypeCode.BYTES),
    ]
    result_rows = [
        [1, base64.b64encode(raw_bytea), base64.b64encode(raw_digest)],
        [2, None, None],
    ]

    def handler(sql, params, ptypes, snap):
        if sql.startswith("SELECT * FROM"):
            return _FakeResult(schema_fields, [], snap)
        if sql == SPANNER_PG_NOT_NULL_COLUMNS_QUERY:
            return iter([["id"]])
        return _FakeResult(result_fields, result_rows, snap)

    backend, _, _ = _connected_backend(handler)
    tbl = backend.table("dvt_core_types", schema="public")

    # Mimic QueryBuilder's nested mutate + projection for --hash alongside a real bytea column.
    qb = QueryBuilder(
        aggregate_fields=[],
        calculated_fields=[
            CalculatedField.hash(
                {"field_alias": "hash__all", consts.CONFIG_DEPTH: 0}, ["s"]
            )
        ],
        filters=[],
        grouped_fields=[],
        comparison_fields=[
            ComparisonField("id"),
            ComparisonField("b"),
            ComparisonField("hash__all"),
        ],
    )
    query = qb.compile(consts.ROW_VALIDATION, tbl)

    pa_table = backend.to_pyarrow(query)

    assert pa_table.schema.field("b").type == pa.binary()
    assert pa_table.schema.field("hash__all").type == pa.binary()
    assert pa_table.to_pylist() == [
        {
            "id": 1,
            "b": raw_bytea,
            "hash__all": raw_digest.hex().encode("ascii"),
        },
        {
            "id": 2,
            "b": None,
            "hash__all": None,
        },
    ]


def test_execute_delegates_to_pyarrow_for_table_and_scalar():
    schema_fields = [_field("id", TypeCode.INT64)]

    def handler(sql, params, ptypes, snap):
        if sql.startswith("SELECT * FROM"):
            return _FakeResult(schema_fields, [], snap)
        if sql == SPANNER_PG_NOT_NULL_COLUMNS_QUERY:
            return iter([["id"]])
        return _FakeResult([_field("id", TypeCode.INT64)], [[10], [20]], snap)

    backend, _, _ = _connected_backend(handler)
    tbl = backend.table("dvt_core_types", schema="public")

    df = backend.execute(tbl.select(["id"]))
    assert df["id"].tolist() == [10, 20]

    scalar_val = backend.execute(tbl.id.count())
    assert scalar_val == 10
