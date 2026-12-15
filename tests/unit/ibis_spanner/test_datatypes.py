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

from unittest import mock

from google.api_core import exceptions as api_exceptions
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.types import StructType, Type, TypeCode
import ibis.expr.datatypes as dt
import pytest

from third_party.ibis.ibis_cloud_spanner import SPANNER_TABLE_EXISTS_QUERY, Backend
from third_party.ibis.ibis_cloud_spanner.datatypes import (
    dtype_from_spanner_field,
    schema_from_spanner,
)


@pytest.mark.parametrize(
    ("type_code", "expected_dtype"),
    [
        (TypeCode.INT64, dt.int64),
        (TypeCode.FLOAT32, dt.float32),
        (TypeCode.FLOAT64, dt.float64),
        (TypeCode.BOOL, dt.boolean),
        (TypeCode.STRING, dt.string),
        (TypeCode.DATE, dt.date),
        (TypeCode.TIMESTAMP, dt.Timestamp(timezone="UTC")),
        (TypeCode.BYTES, dt.binary),
        (TypeCode.NUMERIC, dt.Decimal(38, 9)),
        (TypeCode.JSON, dt.json),
        (TypeCode.UUID, dt.uuid),
    ],
)
def test_dtype_from_spanner_field(type_code, expected_dtype):
    dtype = dtype_from_spanner_field(Type(code=type_code))

    assert dtype == expected_dtype
    assert isinstance(dtype, dt.DataType)


@pytest.mark.parametrize(
    ("element_type_code", "expected_dtype"),
    [
        (TypeCode.INT64, dt.Array(dt.int64)),
        (TypeCode.STRING, dt.Array(dt.string)),
        (TypeCode.NUMERIC, dt.Array(dt.Decimal(38, 9))),
        (TypeCode.UUID, dt.Array(dt.uuid)),
    ],
)
def test_dtype_from_spanner_field_array(element_type_code, expected_dtype):
    field = Type(code=TypeCode.ARRAY, array_element_type=Type(code=element_type_code))

    dtype = dtype_from_spanner_field(field)

    assert dtype == expected_dtype


@pytest.mark.parametrize(
    "type_code",
    [
        getattr(TypeCode, name)
        for name in (
            "STRUCT",
            "PROTO",
            "ENUM",
            "INTERVAL",
            "TYPE_CODE_UNSPECIFIED",
        )
        if hasattr(TypeCode, name)
    ],
)
def test_dtype_from_spanner_field_unsupported(type_code):
    with pytest.raises(
        TypeError, match=f"^Unsupported Spanner data type: {type_code.name}$"
    ):
        dtype_from_spanner_field(Type(code=type_code))


def test_dtype_from_spanner_field_array_of_unsupported():
    field = Type(code=TypeCode.ARRAY, array_element_type=Type(code=TypeCode.STRUCT))

    with pytest.raises(TypeError, match="^Unsupported Spanner data type: STRUCT$"):
        dtype_from_spanner_field(field)


@pytest.mark.filterwarnings("ignore:Unrecognized TypeCode enum value")
def test_dtype_from_spanner_field_unknown_type_code():
    """A type code newer than the installed google-cloud-spanner arrives as a raw int."""
    with pytest.raises(TypeError, match="^Unsupported Spanner data type: 999$"):
        dtype_from_spanner_field(Type(code=999))


@pytest.mark.filterwarnings("ignore:Unrecognized TypeCode enum value")
def test_dtype_from_spanner_field_array_of_unknown_type_code():
    field = Type(code=TypeCode.ARRAY, array_element_type=Type(code=999))

    with pytest.raises(TypeError, match="^Unsupported Spanner data type: 999$"):
        dtype_from_spanner_field(field)


def _schema_result(fields):
    """Return a mocked query result with no rows and these fields."""
    result = mock.MagicMock()
    result.__iter__.return_value = iter([])
    result.fields = fields
    return result


def _backend(fields, not_null_columns=()):
    """Return a Backend with a mocked connected database, and the mocked snapshot.

    The first query returns no rows and these fields, as a schema query does. The second
    returns the NOT NULL column names, get_schema() runs it after the schema query.
    """
    backend = Backend()
    backend.instance = mock.MagicMock()
    backend.database_name = mock.MagicMock()
    snapshot = backend.database_name.snapshot.return_value.__enter__.return_value
    snapshot.execute_sql.side_effect = [
        _schema_result(fields),
        iter([[name] for name in not_null_columns]),
    ]
    return backend, snapshot


def test_backend_get_schema_with_unsupported_type():
    backend, _ = _backend(
        [
            StructType.Field(name="id", type_=Type(code=TypeCode.INT64)),
            StructType.Field(name="col_struct", type_=Type(code=TypeCode.STRUCT)),
        ]
    )

    with pytest.raises(TypeError, match="^Unsupported Spanner data type: STRUCT$"):
        backend.get_schema("dvt_core_types")


def test_schema_from_spanner_with_float32():
    fields = [
        StructType.Field(name="id", type_=Type(code=TypeCode.INT64)),
        StructType.Field(name="col_float32", type_=Type(code=TypeCode.FLOAT32)),
        StructType.Field(name="col_float64", type_=Type(code=TypeCode.FLOAT64)),
    ]

    schema = schema_from_spanner(fields)

    assert schema["id"] == dt.int64
    assert schema["col_float32"] == dt.float32
    assert schema["col_float64"] == dt.float64


def test_backend_get_schema_with_float32():
    backend, _ = _backend(
        [
            StructType.Field(name="id", type_=Type(code=TypeCode.INT64)),
            StructType.Field(name="col_float32", type_=Type(code=TypeCode.FLOAT32)),
        ]
    )

    schema = backend.get_schema("dvt_core_types")

    assert schema["id"] == dt.int64
    assert schema["col_float32"] == dt.float32


def test_backend_get_schema_uses_data_queries_on_connected_database():
    """The table schema comes from a query that returns no rows, not the Admin API.

    Table.schema in google-cloud-spanner reads Database.database_dialect, which calls the
    Admin API. Creating a Database per call leaks a session pool and a maintenance thread.
    """
    backend, mock_snapshot = _backend(
        [StructType.Field(name="id", type_=Type(code=TypeCode.INT64))]
    )

    schema = backend.get_schema("dvt_core_types")

    assert list(schema.names) == ["id"]
    assert (
        mock_snapshot.execute_sql.call_args_list[0].args[0]
        == "SELECT * FROM `dvt_core_types` LIMIT 0"
    )
    assert mock_snapshot.execute_sql.call_count == 2
    backend.database_name.table.assert_not_called()
    backend.database_name.reload.assert_not_called()
    backend.instance.database.assert_not_called()


@pytest.mark.parametrize(
    ("database", "expect_new_database"),
    [
        (None, False),
        ("my-database", False),
        ("other-database", True),
    ],
)
def test_backend_get_schema_database(database, expect_new_database):
    """Only a database id other than the connected one opens another Database."""
    fields = [StructType.Field(name="id", type_=Type(code=TypeCode.INT64))]
    backend, _ = _backend(fields)
    backend.database_name.database_id = "my-database"
    other_database = backend.instance.database.return_value
    other_snapshot = other_database.snapshot.return_value.__enter__.return_value
    other_snapshot.execute_sql.side_effect = [_schema_result(fields), iter([])]

    schema = backend.get_schema("dvt_core_types", database=database)

    assert list(schema.names) == ["id"]
    if expect_new_database:
        backend.instance.database.assert_called_once_with("other-database")
        backend.database_name.snapshot.assert_not_called()
    else:
        backend.instance.database.assert_not_called()
        other_database.snapshot.assert_not_called()


def test_backend_get_schema_marks_not_null_columns():
    backend, mock_snapshot = _backend(
        [
            StructType.Field(name="col_nn", type_=Type(code=TypeCode.INT64)),
            StructType.Field(name="col_nullable", type_=Type(code=TypeCode.STRING)),
        ],
        not_null_columns=["col_nn"],
    )

    schema = backend.get_schema("dvt_null_not_null")

    assert schema["col_nn"] == dt.Int64(nullable=False)
    assert not schema["col_nn"].nullable
    assert schema["col_nullable"].nullable
    assert list(schema.names) == ["col_nn", "col_nullable"]
    sql = mock_snapshot.execute_sql.call_args.args[0]
    assert "is_nullable = 'NO'" in sql
    assert "LOWER(table_name) = LOWER(@table_name)" in sql
    assert mock_snapshot.execute_sql.call_args.kwargs["params"] == {
        "table_name": "dvt_null_not_null"
    }


def test_backend_get_schema_using_query_with_float32():
    backend, mock_snapshot = _backend(
        [
            StructType.Field(name="id", type_=Type(code=TypeCode.INT64)),
            StructType.Field(name="col_float32", type_=Type(code=TypeCode.FLOAT32)),
        ]
    )
    query = "SELECT id, col_float32 FROM dvt_core_types"

    schema = backend._get_schema_using_query(query)

    assert schema["id"] == dt.int64
    assert schema["col_float32"] == dt.float32
    # The query runs as is on the connected database.
    mock_snapshot.execute_sql.assert_called_once_with(query)
    backend.instance.database.assert_not_called()


def test_backend_get_schema_with_uuid():
    """UUID columns map to Ibis UUID, keeping NOT NULL (issue-1881)."""
    backend, _ = _backend(
        [
            StructType.Field(name="id", type_=Type(code=TypeCode.UUID)),
            StructType.Field(name="col_uuid", type_=Type(code=TypeCode.UUID)),
        ],
        not_null_columns=["id"],
    )

    schema = backend.get_schema("dvt_uuid_id")

    assert schema["id"] == dt.UUID(nullable=False)
    assert schema["col_uuid"] == dt.uuid
    assert schema["col_uuid"].nullable


def test_backend_get_schema_using_query_with_uuid():
    """Custom query schemas map UUID columns to Ibis UUID (issue-1881)."""
    backend, _ = _backend(
        [
            StructType.Field(name="id", type_=Type(code=TypeCode.INT64)),
            StructType.Field(name="col_uuid", type_=Type(code=TypeCode.UUID)),
        ]
    )

    schema = backend._get_schema_using_query("SELECT id, col_uuid FROM dvt_uuid_id")

    assert schema["id"] == dt.int64
    assert schema["col_uuid"] == dt.uuid


def _exists_backend(rows):
    """Return a Backend whose connected database returns these rows, and the snapshot."""
    backend = Backend()
    backend.instance = mock.MagicMock()
    backend.database_name = mock.MagicMock()
    snapshot = backend.database_name.snapshot.return_value.__enter__.return_value
    snapshot.execute_sql.return_value = iter(rows)
    return backend, snapshot


def test_backend_exists_table():
    """Existence comes from a bound information_schema query, not the Admin API.

    The table itself is not queried, so a table with column types DVT does not support
    (e.g. PROTO) exists, where get_schema() on it raises TypeError.
    """
    backend, mock_snapshot = _exists_backend([["dvt_core_types"]])

    assert backend.exists_table("DVT_Core_Types") is True
    mock_snapshot.execute_sql.assert_called_once_with(
        SPANNER_TABLE_EXISTS_QUERY,
        params={"table_name": "DVT_Core_Types"},
        param_types={"table_name": param_types.STRING},
    )
    assert "information_schema.tables" in SPANNER_TABLE_EXISTS_QUERY
    assert "LOWER(table_name) = LOWER(@table_name)" in SPANNER_TABLE_EXISTS_QUERY
    backend.database_name.table.assert_not_called()
    backend.instance.database.assert_not_called()


def test_backend_exists_table_not_found():
    backend, _ = _exists_backend([])

    assert backend.exists_table("no_such_table") is False


@pytest.mark.parametrize(
    ("database", "expect_new_database"),
    [
        (None, False),
        ("my-database", False),
        ("other-database", True),
    ],
)
def test_backend_exists_table_database(database, expect_new_database):
    """Only a database id other than the connected one opens another Database."""
    backend, _ = _exists_backend([["dvt_core_types"]])
    backend.database_name.database_id = "my-database"
    other_database = backend.instance.database.return_value
    other_snapshot = other_database.snapshot.return_value.__enter__.return_value
    other_snapshot.execute_sql.return_value = iter([["dvt_core_types"]])

    assert backend.exists_table("dvt_core_types", database=database) is True
    if expect_new_database:
        backend.instance.database.assert_called_once_with("other-database")
        backend.database_name.snapshot.assert_not_called()
    else:
        backend.instance.database.assert_not_called()
        other_database.snapshot.assert_not_called()


def test_backend_exists_table_errors_are_raised():
    """A query error is not reported as a missing table."""
    backend, mock_snapshot = _exists_backend([])
    mock_snapshot.execute_sql.side_effect = api_exceptions.PermissionDenied("denied")

    with pytest.raises(api_exceptions.PermissionDenied):
        backend.exists_table("dvt_core_types")
