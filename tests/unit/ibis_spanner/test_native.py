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

"""Unit tests for the native Spanner helpers in third_party/ibis/ibis_cloud_spanner/native.py."""

from types import SimpleNamespace
from unittest import mock

from google.cloud.spanner_v1.streamed import StreamedResultSet
from google.cloud.spanner_v1.types import StructType, Type, TypeCode
import ibis.expr.datatypes as dt
import pyarrow
import pytest

from third_party.ibis.ibis_cloud_spanner import native


class _FakeResult:
    """Stand-in for google-cloud-spanner's StreamedResultSet.

    Field metadata is only available once reading has started, and reading after the
    snapshot has closed fails.
    """

    def __init__(self, fields, rows, snapshot):
        self._fields = fields
        self._rows = rows
        self._snapshot = snapshot
        self._started = False

    def __iter__(self):
        assert not self._snapshot.closed, "result read after the snapshot closed"
        self._started = True
        for row in self._rows:
            assert not self._snapshot.closed, "row read after the snapshot closed"
            yield row

    @property
    def fields(self):
        assert self._started, "fields read before the first response"
        return self._fields

    @property
    def metadata(self):
        if not self._started:
            return None
        return SimpleNamespace(row_type=SimpleNamespace(fields=self._fields))


class _FakeSnapshot:
    def __init__(self, fields, rows):
        self._fields = fields
        self._rows = rows
        self.closed = False
        self.sql = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.closed = True

    def execute_sql(self, sql):
        self.sql = sql
        return _FakeResult(self._fields, self._rows, snapshot=self)


def _database(fields, rows):
    """Return a mocked Database and the fake snapshot it returns."""
    snapshot = _FakeSnapshot(fields, rows)
    database = mock.MagicMock()
    database.snapshot.return_value = snapshot
    return database, snapshot


FIELDS = [
    StructType.Field(name="id", type_=Type(code=TypeCode.INT64)),
    StructType.Field(name="col_string", type_=Type(code=TypeCode.STRING)),
]
FALLBACK_SCHEMA = pyarrow.schema([pyarrow.field("fallback", pyarrow.int32())])


@mock.patch("third_party.ibis.ibis_cloud_spanner.native.spanner.Client")
def test_create_spanner_handles(mock_client_class):
    credentials = mock.sentinel.credentials

    client, instance, database = native.create_spanner_handles(
        "my-instance", "my-database", project_id="my-project", credentials=credentials
    )

    mock_client_class.assert_called_once_with(
        project="my-project", credentials=credentials, client_options=None
    )
    assert client is mock_client_class.return_value
    client.instance.assert_called_once_with("my-instance")
    assert instance is client.instance.return_value
    instance.database.assert_called_once_with("my-database")
    assert database is instance.database.return_value


@mock.patch("third_party.ibis.ibis_cloud_spanner.native.spanner.Client")
def test_create_spanner_handles_api_endpoint(mock_client_class):
    native.create_spanner_handles(
        "my-instance",
        "my-database",
        api_endpoint="https://spanner-mypsc.p.googleapis.com",
    )

    options = mock_client_class.call_args.kwargs["client_options"]
    assert options.api_endpoint == "https://spanner-mypsc.p.googleapis.com"


@pytest.mark.parametrize(
    ("dialect_rows", "expected"),
    [
        ([["GOOGLE_STANDARD_SQL"]], native.SPANNER_DIALECT_GOOGLE_STANDARD_SQL),
        ([["POSTGRESQL"]], native.SPANNER_DIALECT_POSTGRESQL),
        # Defensive: no row returned, assume GoogleSQL.
        ([], native.SPANNER_DIALECT_GOOGLE_STANDARD_SQL),
    ],
)
def test_detect_database_dialect(dialect_rows, expected):
    """The dialect comes from a data query, not the Admin API."""
    database, snapshot = _database([], dialect_rows)

    assert native.detect_database_dialect(database) == expected
    assert snapshot.sql == native.SPANNER_DIALECT_QUERY
    assert snapshot.closed
    database.reload.assert_not_called()


@pytest.mark.parametrize("rows", [[], [[1, "a"], [2, "b"]]])
def test_schema_from_query(rows):
    """The schema comes from the field metadata, with or without rows."""
    database, snapshot = _database(FIELDS, rows)

    schema = native.schema_from_query(database, "SELECT * FROM `t` LIMIT 0")

    assert dict(schema.items()) == {"id": dt.int64, "col_string": dt.string}
    assert snapshot.sql == "SELECT * FROM `t` LIMIT 0"
    assert snapshot.closed


def test_execute_to_pyarrow_batches():
    """Rows are read inside the snapshot and typed from the result's fields."""
    database, snapshot = _database(FIELDS, [[1, "a"], [2, "b"], [3, None]])

    reader = native.execute_to_pyarrow_batches(
        database, "SELECT 1", FALLBACK_SCHEMA, chunk_size=2
    )

    assert snapshot.sql == "SELECT 1"
    assert snapshot.closed
    assert reader.schema == pyarrow.schema(
        [
            pyarrow.field("id", pyarrow.int64()),
            pyarrow.field("col_string", pyarrow.string()),
        ]
    )
    batches = list(reader)
    assert [batch.num_rows for batch in batches] == [2, 1]
    assert pyarrow.Table.from_batches(batches).to_pylist() == [
        {"id": 1, "col_string": "a"},
        {"id": 2, "col_string": "b"},
        {"id": 3, "col_string": None},
    ]


def test_execute_to_pyarrow_batches_no_rows():
    database, _ = _database(FIELDS, [])

    reader = native.execute_to_pyarrow_batches(database, "SELECT 1", FALLBACK_SCHEMA)

    assert reader.schema.names == ["id", "col_string"]
    assert list(reader) == []


def test_execute_to_pyarrow_batches_no_field_metadata():
    """A stream that returned no responses has no fields, the fallback schema is used."""
    database = mock.MagicMock()
    snapshot = database.snapshot.return_value.__enter__.return_value
    snapshot.execute_sql.return_value = StreamedResultSet(iter([]))

    reader = native.execute_to_pyarrow_batches(database, "SELECT 1", FALLBACK_SCHEMA)

    assert reader.schema == FALLBACK_SCHEMA
    assert list(reader) == []
